//! Planner and Volcano-style executor. A statement runs inside one
//! transaction (`&mut Txn`); operators pull rows from their input with
//! `next`. Access paths, in order of preference: point lookup on the
//! primary key, range on a primary-key prefix, secondary-index prefix or
//! range followed by primary lookups, full scan. Joins are index nested
//! loops: the inner side is probed with the equality columns of `ON`.

use super::ast::*;
use super::catalog::{self, Index, Table};
use super::value::{
    compare, decode_key, decode_tuple_prefix, encode_eq_key, encode_key, encode_tuple, total_cmp,
    Type, Value,
};
use crate::error::{Error, Result};
use crate::txn::{Txn, TxnIter};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, VecDeque};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    /// Rows written by INSERT, UPDATE or DELETE.
    pub affected: u64,
}

type Row = Vec<Value>;

fn invalid(msg: impl Into<String>) -> Error {
    Error::InvalidArgument(msg.into())
}

// ---- scopes and binding ---------------------------------------------------

/// Names of the columns of a row flowing between operators.
#[derive(Clone, Debug, Default)]
pub struct Scope {
    cols: Vec<(String, String)>,
}

impl Scope {
    fn for_table(label: &str, table: &Table) -> Scope {
        Scope {
            cols: table
                .columns
                .iter()
                .map(|c| (label.to_string(), c.name.clone()))
                .collect(),
        }
    }

    fn concat(&self, other: &Scope) -> Scope {
        let mut cols = self.cols.clone();
        cols.extend(other.cols.iter().cloned());
        Scope { cols }
    }

    fn resolve(&self, table: Option<&str>, name: &str) -> Result<usize> {
        let matches: Vec<usize> = self
            .cols
            .iter()
            .enumerate()
            .filter(|(_, (t, c))| {
                c.eq_ignore_ascii_case(name) && table.is_none_or(|q| t.eq_ignore_ascii_case(q))
            })
            .map(|(i, _)| i)
            .collect();
        match matches.len() {
            1 => Ok(matches[0]),
            0 => Err(invalid(format!(
                "unknown column {}{name}",
                table.map(|t| format!("{t}.")).unwrap_or_default()
            ))),
            _ => Err(invalid(format!("ambiguous column {name}"))),
        }
    }
}

/// Replace column references with row positions.
fn bind(e: &Expr, scope: &Scope) -> Result<Expr> {
    Ok(match e {
        Expr::Column { table, name } => Expr::Bound(scope.resolve(table.as_deref(), name)?),
        Expr::Literal(_) | Expr::Bound(_) => e.clone(),
        Expr::Bin { op, left, right } => Expr::Bin {
            op: *op,
            left: Box::new(bind(left, scope)?),
            right: Box::new(bind(right, scope)?),
        },
        Expr::Not(x) => Expr::Not(Box::new(bind(x, scope)?)),
        Expr::Neg(x) => Expr::Neg(Box::new(bind(x, scope)?)),
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(bind(expr, scope)?),
            negated: *negated,
        },
        Expr::Between { expr, low, high } => Expr::Between {
            expr: Box::new(bind(expr, scope)?),
            low: Box::new(bind(low, scope)?),
            high: Box::new(bind(high, scope)?),
        },
        Expr::InList { expr, list } => Expr::InList {
            expr: Box::new(bind(expr, scope)?),
            list: list.iter().map(|x| bind(x, scope)).collect::<Result<_>>()?,
        },
        Expr::Func { name, args, star } => Expr::Func {
            name: name.clone(),
            args: args.iter().map(|x| bind(x, scope)).collect::<Result<_>>()?,
            star: *star,
        },
    })
}

fn is_constant(e: &Expr) -> bool {
    match e {
        Expr::Literal(_) => true,
        Expr::Column { .. } | Expr::Bound(_) => false,
        Expr::Bin { left, right, .. } => is_constant(left) && is_constant(right),
        Expr::Not(x) | Expr::Neg(x) => is_constant(x),
        Expr::IsNull { expr, .. } => is_constant(expr),
        Expr::Between { expr, low, high } => {
            is_constant(expr) && is_constant(low) && is_constant(high)
        }
        Expr::InList { expr, list } => is_constant(expr) && list.iter().all(is_constant),
        Expr::Func { args, star, .. } => !*star && args.iter().all(is_constant),
    }
}

// ---- evaluation -------------------------------------------------------------

pub fn eval(e: &Expr, row: &[Value]) -> Result<Value> {
    Ok(match e {
        Expr::Literal(v) => v.clone(),
        Expr::Bound(i) => row.get(*i).cloned().unwrap_or(Value::Null),
        Expr::Column { name, .. } => return Err(invalid(format!("unbound column {name}"))),
        Expr::Bin { op, left, right } => {
            let l = eval(left, row)?;
            match op {
                BinOp::And => {
                    if l == Value::Bool(false) {
                        return Ok(Value::Bool(false));
                    }
                    let r = eval(right, row)?;
                    match (l, r) {
                        (Value::Bool(a), Value::Bool(b)) => Value::Bool(a && b),
                        (Value::Null, Value::Bool(false)) | (Value::Bool(false), Value::Null) => {
                            Value::Bool(false)
                        }
                        _ => Value::Null,
                    }
                }
                BinOp::Or => {
                    if l == Value::Bool(true) {
                        return Ok(Value::Bool(true));
                    }
                    let r = eval(right, row)?;
                    match (l, r) {
                        (Value::Bool(a), Value::Bool(b)) => Value::Bool(a || b),
                        (Value::Null, Value::Bool(true)) | (Value::Bool(true), Value::Null) => {
                            Value::Bool(true)
                        }
                        _ => Value::Null,
                    }
                }
                BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                    let r = eval(right, row)?;
                    match compare(&l, &r) {
                        None => Value::Null,
                        Some(o) => Value::Bool(match op {
                            BinOp::Eq => o == Ordering::Equal,
                            BinOp::Ne => o != Ordering::Equal,
                            BinOp::Lt => o == Ordering::Less,
                            BinOp::Le => o != Ordering::Greater,
                            BinOp::Gt => o == Ordering::Greater,
                            _ => o != Ordering::Less,
                        }),
                    }
                }
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
                    let r = eval(right, row)?;
                    arith(*op, &l, &r)?
                }
            }
        }
        Expr::Not(x) => match eval(x, row)? {
            Value::Bool(b) => Value::Bool(!b),
            Value::Null => Value::Null,
            v => return Err(invalid(format!("NOT applied to {v}"))),
        },
        Expr::Neg(x) => match eval(x, row)? {
            Value::Int(i) => Value::Int(-i),
            Value::Float(f) => Value::Float(-f),
            Value::Null => Value::Null,
            v => return Err(invalid(format!("cannot negate {v}"))),
        },
        Expr::IsNull { expr, negated } => Value::Bool(eval(expr, row)?.is_null() != *negated),
        Expr::Between { expr, low, high } => {
            let v = eval(expr, row)?;
            let lo = eval(low, row)?;
            let hi = eval(high, row)?;
            match (compare(&v, &lo), compare(&v, &hi)) {
                (Some(a), Some(b)) => Value::Bool(a != Ordering::Less && b != Ordering::Greater),
                _ => Value::Null,
            }
        }
        Expr::InList { expr, list } => {
            let v = eval(expr, row)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let mut saw_null = false;
            for x in list {
                let xv = eval(x, row)?;
                match compare(&v, &xv) {
                    Some(Ordering::Equal) => return Ok(Value::Bool(true)),
                    None if xv.is_null() => saw_null = true,
                    _ => {}
                }
            }
            if saw_null {
                Value::Null
            } else {
                Value::Bool(false)
            }
        }
        Expr::Func { name, args, star } => {
            if *star || is_aggregate(name) {
                return Err(invalid(format!("aggregate {name} is not allowed here")));
            }
            let vals: Vec<Value> = args.iter().map(|a| eval(a, row)).collect::<Result<_>>()?;
            scalar(name, &vals)?
        }
    })
}

fn arith(op: BinOp, l: &Value, r: &Value) -> Result<Value> {
    if l.is_null() || r.is_null() {
        return Ok(Value::Null);
    }
    if let (Value::Int(a), Value::Int(b)) = (l, r) {
        return Ok(Value::Int(match op {
            BinOp::Add => a.wrapping_add(*b),
            BinOp::Sub => a.wrapping_sub(*b),
            BinOp::Mul => a.wrapping_mul(*b),
            BinOp::Div => {
                if *b == 0 {
                    return Err(invalid("division by zero"));
                }
                a.wrapping_div(*b)
            }
            _ => {
                if *b == 0 {
                    return Err(invalid("division by zero"));
                }
                a.wrapping_rem(*b)
            }
        }));
    }
    let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) else {
        return Err(invalid(format!("arithmetic on {l} and {r}")));
    };
    Ok(Value::Float(match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div => a / b,
        _ => a % b,
    }))
}

fn scalar(name: &str, args: &[Value]) -> Result<Value> {
    let one = || args.first().cloned().unwrap_or(Value::Null);
    Ok(match name {
        "ABS" => match one() {
            Value::Int(i) => Value::Int(i.abs()),
            Value::Float(f) => Value::Float(f.abs()),
            v => v,
        },
        "LENGTH" => match one() {
            Value::Text(s) => Value::Int(s.chars().count() as i64),
            Value::Bytes(b) => Value::Int(b.len() as i64),
            Value::Null => Value::Null,
            v => return Err(invalid(format!("LENGTH of {v}"))),
        },
        "LOWER" => match one() {
            Value::Text(s) => Value::Text(s.to_lowercase()),
            v => v,
        },
        "UPPER" => match one() {
            Value::Text(s) => Value::Text(s.to_uppercase()),
            v => v,
        },
        "COALESCE" => args
            .iter()
            .find(|v| !v.is_null())
            .cloned()
            .unwrap_or(Value::Null),
        _ => return Err(invalid(format!("unknown function {name}"))),
    })
}

// ---- rows on disk -------------------------------------------------------------

pub(crate) fn decode_row(table: &Table, key: &[u8], value: &[u8]) -> Result<Row> {
    let prefix = table.key_prefix().len();
    let mut pos = prefix;
    let mut row = vec![Value::Null; table.columns.len()];
    for &i in &table.pk {
        row[i] = decode_key(key, &mut pos, table.columns[i].ty)?;
    }
    let non_pk = table.non_pk();
    let types: Vec<Type> = non_pk.iter().map(|&i| table.columns[i].ty).collect();
    // Rows written before `ALTER TABLE ... ADD COLUMN` hold fewer values;
    // the added columns read as their defaults.
    let v1 = table.v1_values.unwrap_or(types.len());
    let vals = decode_tuple_prefix(value, &types, v1)?;
    let got = vals.len();
    for (&i, v) in non_pk.iter().zip(vals) {
        row[i] = v;
    }
    for &i in &non_pk[got..] {
        row[i] = table.default_of(i)?;
    }
    Ok(row)
}

fn encode_row_value(table: &Table, row: &[Value]) -> Vec<u8> {
    let vals: Vec<Value> = table.non_pk().into_iter().map(|i| row[i].clone()).collect();
    encode_tuple(&vals)
}

fn end_bound(e: &[u8]) -> Option<&[u8]> {
    if e.is_empty() {
        None
    } else {
        Some(e)
    }
}

// ---- access paths -------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct ColBounds {
    eq: Option<Value>,
    lo: Option<Value>,
    hi: Option<(Value, bool)>,
}

/// Per-column constraints a conjunction places on a table's columns.
fn collect_bounds(
    pred: Option<&Expr>,
    scope: &Scope,
    table_label: &str,
    table: &Table,
) -> Vec<ColBounds> {
    let mut out = vec![ColBounds::default(); table.columns.len()];
    let Some(pred) = pred else { return out };
    let mut conjuncts = Vec::new();
    split_and(pred, &mut conjuncts);
    let col_of = |e: &Expr| -> Option<usize> {
        if let Expr::Column { table: t, name } = e {
            if t.as_deref()
                .is_none_or(|t| t.eq_ignore_ascii_case(table_label))
                && scope.resolve(t.as_deref(), name).is_ok()
            {
                return table.column(name);
            }
        }
        None
    };
    for c in conjuncts {
        match c {
            Expr::Bin { op, left, right } => {
                let (col, val, op) = match (col_of(left), col_of(right)) {
                    (Some(i), None) if is_constant(right) => (i, eval(right, &[]), *op),
                    (None, Some(i)) if is_constant(left) => (i, eval(left, &[]), flip(*op)),
                    _ => continue,
                };
                let Ok(val) = val else { continue };
                if val.is_null() {
                    continue;
                }
                let Ok(val) = val.coerce(table.columns[col].ty) else {
                    continue;
                };
                let b = &mut out[col];
                match op {
                    BinOp::Eq => b.eq = Some(val),
                    BinOp::Gt | BinOp::Ge => {
                        if b.lo
                            .as_ref()
                            .is_none_or(|l| compare(&val, l) == Some(Ordering::Greater))
                        {
                            b.lo = Some(val);
                        }
                    }
                    BinOp::Lt | BinOp::Le => {
                        let incl = op == BinOp::Le;
                        if b.hi
                            .as_ref()
                            .is_none_or(|(h, _)| compare(&val, h) == Some(Ordering::Less))
                        {
                            b.hi = Some((val, incl));
                        }
                    }
                    _ => {}
                }
            }
            Expr::Between { expr, low, high } => {
                if let Some(i) = col_of(expr) {
                    if is_constant(low) && is_constant(high) {
                        if let (Ok(lo), Ok(hi)) = (eval(low, &[]), eval(high, &[])) {
                            let ty = table.columns[i].ty;
                            if let (Ok(lo), Ok(hi)) = (lo.coerce(ty), hi.coerce(ty)) {
                                if !lo.is_null() && !hi.is_null() {
                                    out[i].lo = Some(lo);
                                    out[i].hi = Some((hi, true));
                                }
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn flip(op: BinOp) -> BinOp {
    match op {
        BinOp::Lt => BinOp::Gt,
        BinOp::Le => BinOp::Ge,
        BinOp::Gt => BinOp::Lt,
        BinOp::Ge => BinOp::Le,
        o => o,
    }
}

fn split_and<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::Bin {
        op: BinOp::And,
        left,
        right,
    } = e
    {
        split_and(left, out);
        split_and(right, out);
    } else {
        out.push(e);
    }
}

#[derive(Clone, Debug)]
enum Access {
    /// Exact primary key.
    Point(Vec<u8>),
    /// Primary-key range `[start, end)`; empty end = to the table's end.
    Range(Vec<u8>, Vec<u8>),
    /// Secondary-index range, then primary lookups.
    IndexRange(Index, Vec<u8>, Vec<u8>),
    Full,
}

/// Key range for a key made of `cols` given per-column bounds; returns the
/// range and how selective it is (eq columns * 2 + 1 per range column).
fn key_range(
    prefix: Vec<u8>,
    cols: &[usize],
    bounds: &[ColBounds],
) -> (Vec<u8>, Vec<u8>, usize, bool) {
    let mut start = prefix.clone();
    let mut score = 0;
    let mut all_eq = true;
    for &c in cols {
        if let Some(v) = &bounds[c].eq {
            encode_key(&mut start, v);
            score += 2;
            continue;
        }
        all_eq = false;
        let b = &bounds[c];
        if b.lo.is_none() && b.hi.is_none() {
            break;
        }
        score += 1;
        let mut end = start.clone();
        if let Some(lo) = &b.lo {
            encode_key(&mut start, lo);
        }
        match &b.hi {
            Some((hi, incl)) => {
                encode_key(&mut end, hi);
                if *incl {
                    end = catalog::prefix_end(&end);
                }
            }
            None => end = catalog::prefix_end(&end),
        }
        return (start, end, score, false);
    }
    let end = catalog::prefix_end(&start);
    (start, end, score, all_eq)
}

fn plan_access(table: &Table, indexes: &[Index], bounds: &[ColBounds]) -> Access {
    let (start, end, pk_score, all_eq) = key_range(table.key_prefix(), &table.pk, bounds);
    if all_eq && pk_score > 0 {
        return Access::Point(start);
    }
    let mut best: Option<(usize, Access)> = if pk_score > 0 {
        Some((pk_score, Access::Range(start, end)))
    } else {
        None
    };
    // A write-only index (online build in progress) is maintained by DML
    // but not yet complete, so reads must not use it.
    for ix in indexes
        .iter()
        .filter(|ix| ix.state == catalog::IndexState::Public)
    {
        let (s, e, score, _) = key_range(ix.key_prefix(), &ix.columns, bounds);
        if score > 0 && best.as_ref().is_none_or(|(b, _)| score > *b) {
            best = Some((score, Access::IndexRange(ix.clone(), s, e)));
        }
    }
    match best {
        Some((_, a)) => a,
        None => Access::Full,
    }
}

// ---- operators ----------------------------------------------------------------

trait Op {
    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>>;

    /// Append the join operators of this plan, outermost first: tests pin
    /// which operator the planner built with it.
    #[cfg(test)]
    fn joins(&self, _out: &mut Vec<&'static str>) {}
}

struct TableScan {
    table: Table,
    access: Option<Access>,
    iter: Option<TxnIter>,
    point_done: bool,
}

impl TableScan {
    fn new(table: Table, access: Access) -> TableScan {
        TableScan {
            table,
            access: Some(access),
            iter: None,
            point_done: false,
        }
    }
}

impl Op for TableScan {
    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>> {
        if self.iter.is_none() {
            match self.access.take().unwrap() {
                Access::Point(k) => {
                    if self.point_done {
                        return Ok(None);
                    }
                    self.point_done = true;
                    self.access = Some(Access::Point(k.clone()));
                    return match txn.get(&k)? {
                        Some(v) => Ok(Some(decode_row(&self.table, &k, &v)?)),
                        None => Ok(None),
                    };
                }
                Access::Range(s, e) => {
                    self.iter = Some(txn.scan(Some(&s), end_bound(&e))?);
                }
                Access::Full => {
                    let p = self.table.key_prefix();
                    let e = catalog::prefix_end(&p);
                    self.iter = Some(txn.scan(Some(&p), end_bound(&e))?);
                }
                Access::IndexRange(..) => unreachable!("index access uses IndexScan"),
            }
        }
        match self.iter.as_mut().unwrap().next() {
            Some(kv) => {
                let (k, v) = kv?;
                Ok(Some(decode_row(&self.table, &k, &v)?))
            }
            None => Ok(None),
        }
    }
}

struct IndexScan {
    table: Table,
    index: Index,
    range: Option<(Vec<u8>, Vec<u8>)>,
    iter: Option<TxnIter>,
}

impl Op for IndexScan {
    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>> {
        if self.iter.is_none() {
            let (s, e) = self.range.take().unwrap();
            self.iter = Some(txn.scan(Some(&s), end_bound(&e))?);
        }
        loop {
            let Some(kv) = self.iter.as_mut().unwrap().next() else {
                return Ok(None);
            };
            let (k, _) = kv?;
            // Skip the index columns, decode the primary key, look the row up.
            let mut pos = self.index.key_prefix().len();
            for &c in &self.index.columns {
                decode_key(&k, &mut pos, self.table.columns[c].ty)?;
            }
            let mut pk = Vec::with_capacity(self.table.pk.len());
            for &c in &self.table.pk {
                pk.push(decode_key(&k, &mut pos, self.table.columns[c].ty)?);
            }
            let rk = self.table.key_for(&pk);
            if let Some(v) = txn.get(&rk)? {
                return Ok(Some(decode_row(&self.table, &rk, &v)?));
            }
            // A dangling entry cannot happen inside one transaction; skip.
        }
    }
}

fn scan_op(table: &Table, access: Access) -> Box<dyn Op> {
    match access {
        Access::IndexRange(index, s, e) => Box::new(IndexScan {
            table: table.clone(),
            index,
            range: Some((s, e)),
            iter: None,
        }),
        a => Box::new(TableScan::new(table.clone(), a)),
    }
}

struct Filter {
    input: Box<dyn Op>,
    pred: Expr,
}

impl Op for Filter {
    #[cfg(test)]
    fn joins(&self, out: &mut Vec<&'static str>) {
        self.input.joins(out);
    }

    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>> {
        loop {
            let Some(row) = self.input.next(txn)? else {
                return Ok(None);
            };
            if eval(&self.pred, &row)?.truthy() {
                return Ok(Some(row));
            }
        }
    }
}

struct Limit {
    input: Box<dyn Op>,
    skip: u64,
    remaining: u64,
}

impl Op for Limit {
    #[cfg(test)]
    fn joins(&self, out: &mut Vec<&'static str>) {
        self.input.joins(out);
    }

    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>> {
        while self.skip > 0 {
            if self.input.next(txn)?.is_none() {
                return Ok(None);
            }
            self.skip -= 1;
        }
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        self.input.next(txn)
    }
}

/// Index nested-loop join: for every outer row, probe the inner table with
/// the `ON` equalities that bind an inner column to an outer expression,
/// then apply the rest of `ON` to the combined row. Chosen only when those
/// equalities give the inner table a primary-key or index access path;
/// otherwise [`HashJoin`] reads the inner table once.
struct NestedLoopJoin {
    outer: Box<dyn Op>,
    inner: Table,
    inner_indexes: Vec<Index>,
    /// (inner column, expression over the outer row)
    eq: Vec<(usize, Expr)>,
    residual: Option<Expr>,
    outer_width: usize,
    /// `LEFT JOIN`: an outer row with no match is emitted NULL-padded.
    left: bool,
    current: Option<Row>,
    matches: VecDeque<Row>,
}

impl Op for NestedLoopJoin {
    #[cfg(test)]
    fn joins(&self, out: &mut Vec<&'static str>) {
        out.push("index nested loop");
        self.outer.joins(out);
    }

    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>> {
        loop {
            if let Some(inner) = self.matches.pop_front() {
                let mut row = self.current.clone().unwrap();
                row.extend(inner);
                return Ok(Some(row));
            }
            let Some(outer) = self.outer.next(txn)? else {
                return Ok(None);
            };
            let mut bounds = vec![ColBounds::default(); self.inner.columns.len()];
            let mut skip = false;
            for (col, e) in &self.eq {
                let v = eval(e, &outer)?;
                if v.is_null() {
                    skip = true;
                    break;
                }
                // A value with no spelling in the column's type (a FLOAT
                // against an INT column) can still equal a stored one, so
                // it gives the scan no bound and the re-check below decides.
                if let Ok(k) = v.coerce(self.inner.columns[*col].ty) {
                    bounds[*col].eq = Some(k);
                }
            }
            if skip {
                // A NULL join key matches nothing.
                if self.left {
                    self.matches
                        .push_back(vec![Value::Null; self.inner.columns.len()]);
                    self.current = Some(outer);
                }
                continue;
            }
            let access = plan_access(&self.inner, &self.inner_indexes, &bounds);
            let mut scan = scan_op(&self.inner, access);
            let mut combined = outer.clone();
            combined.resize(self.outer_width, Value::Null);
            while let Some(inner) = scan.next(txn)? {
                combined.truncate(self.outer_width);
                combined.extend(inner.iter().cloned());
                let eq_ok = self.eq.iter().all(|(c, e)| {
                    compare(&eval(e, &outer).unwrap_or(Value::Null), &inner[*c])
                        == Some(Ordering::Equal)
                });
                if !eq_ok {
                    continue;
                }
                if let Some(r) = &self.residual {
                    if !eval(r, &combined)?.truthy() {
                        continue;
                    }
                }
                self.matches.push_back(inner);
            }
            if self.left && self.matches.is_empty() {
                self.matches
                    .push_back(vec![Value::Null; self.inner.columns.len()]);
            }
            self.current = Some(outer);
        }
    }
}

/// Hash join: reads the inner table once into a map from its join-key
/// values (the `ON` equalities' inner columns, encoded like index keys) to
/// rows, then probes it with each outer row. Used when the equalities give
/// the inner table no primary-key or index access path, so an index
/// nested loop would scan the whole inner table once per outer row. With no
/// equalities at all the key is empty and every outer row is checked
/// against every inner row, but the inner table is still read only once.
/// Inner rows with a NULL key never match and are not stored. The map
/// holds the whole inner table in memory.
struct HashJoin {
    outer: Box<dyn Op>,
    /// Taken on the first `next`, when the map is built.
    inner: Option<Table>,
    inner_types: Vec<Type>,
    /// (inner column, expression over the outer row)
    eq: Vec<(usize, Expr)>,
    residual: Option<Expr>,
    outer_width: usize,
    inner_width: usize,
    left: bool,
    map: HashMap<Vec<u8>, Vec<Row>>,
    current: Option<Row>,
    matches: VecDeque<Row>,
}

impl HashJoin {
    fn build(&mut self, txn: &mut Txn<'_>) -> Result<()> {
        let Some(inner) = self.inner.take() else {
            return Ok(());
        };
        let mut scan = scan_op(&inner, Access::Full);
        'rows: while let Some(row) = scan.next(txn)? {
            let mut key = Vec::new();
            for (c, _) in &self.eq {
                if row[*c].is_null() {
                    continue 'rows;
                }
                encode_eq_key(&mut key, &row[*c]);
            }
            self.map.entry(key).or_default().push(row);
        }
        Ok(())
    }
}

impl Op for HashJoin {
    #[cfg(test)]
    fn joins(&self, out: &mut Vec<&'static str>) {
        out.push("hash");
        self.outer.joins(out);
    }

    fn next(&mut self, txn: &mut Txn<'_>) -> Result<Option<Row>> {
        self.build(txn)?;
        loop {
            if let Some(inner) = self.matches.pop_front() {
                let mut row = self.current.clone().unwrap();
                row.extend(inner);
                return Ok(Some(row));
            }
            let Some(outer) = self.outer.next(txn)? else {
                return Ok(None);
            };
            // The probe key: each outer value coerced to its inner column's
            // type, as the index nested loop does. NULL matches nothing. A
            // value with no spelling in that type (a FLOAT against an INT
            // column) can still equal a stored one, and has no bucket: the
            // key is dropped and every inner row is checked.
            let mut key = Some(Vec::new());
            let mut probe = Vec::with_capacity(self.eq.len());
            let mut null_key = false;
            for (c, e) in &self.eq {
                let v = eval(e, &outer)?;
                if v.is_null() {
                    null_key = true;
                    break;
                }
                match (key.as_mut(), v.clone().coerce(self.inner_types[*c])) {
                    (Some(key), Ok(k)) => encode_eq_key(key, &k),
                    _ => key = None,
                }
                probe.push(v);
            }
            if !null_key {
                let candidates: Box<dyn Iterator<Item = &Row> + '_> = match &key {
                    Some(key) => Box::new(self.map.get(key).into_iter().flatten()),
                    None => Box::new(self.map.values().flatten()),
                };
                let mut combined = outer.clone();
                combined.resize(self.outer_width, Value::Null);
                for inner in candidates {
                    let eq_ok = self
                        .eq
                        .iter()
                        .zip(&probe)
                        .all(|((c, _), v)| compare(v, &inner[*c]) == Some(Ordering::Equal));
                    if !eq_ok {
                        continue;
                    }
                    if let Some(r) = &self.residual {
                        combined.truncate(self.outer_width);
                        combined.extend(inner.iter().cloned());
                        if !eval(r, &combined)?.truthy() {
                            continue;
                        }
                    }
                    self.matches.push_back(inner.clone());
                }
            }
            if self.left && self.matches.is_empty() {
                self.matches.push_back(vec![Value::Null; self.inner_width]);
            }
            self.current = Some(outer);
        }
    }
}

// ---- aggregation --------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

#[derive(Clone, Debug)]
struct Agg {
    kind: AggKind,
    /// `None` for `COUNT(*)`.
    arg: Option<Expr>,
}

#[derive(Clone, Debug, Default)]
struct AggState {
    rows: i64,
    non_null: i64,
    sum_i: i64,
    sum_f: f64,
    float: bool,
    min: Value,
    max: Value,
}

impl AggState {
    fn add(&mut self, v: Option<&Value>) {
        self.rows += 1;
        let Some(v) = v else { return };
        if v.is_null() {
            return;
        }
        self.non_null += 1;
        match v {
            Value::Int(i) | Value::Timestamp(i) => {
                if self.float {
                    self.sum_f += *i as f64;
                } else {
                    match self.sum_i.checked_add(*i) {
                        Some(s) => self.sum_i = s,
                        None => {
                            self.float = true;
                            self.sum_f = self.sum_i as f64 + *i as f64;
                        }
                    }
                }
            }
            Value::Float(f) => {
                if !self.float {
                    self.float = true;
                    self.sum_f = self.sum_i as f64;
                }
                self.sum_f += f;
            }
            _ => {}
        }
        if self.min.is_null() || total_cmp(v, &self.min) == Ordering::Less {
            self.min = v.clone();
        }
        if self.max.is_null() || total_cmp(v, &self.max) == Ordering::Greater {
            self.max = v.clone();
        }
    }

    fn result(&self, kind: AggKind, star: bool) -> Value {
        match kind {
            AggKind::Count => Value::Int(if star { self.rows } else { self.non_null }),
            AggKind::Sum => {
                if self.non_null == 0 {
                    Value::Null
                } else if self.float {
                    Value::Float(self.sum_f)
                } else {
                    Value::Int(self.sum_i)
                }
            }
            AggKind::Avg => {
                if self.non_null == 0 {
                    Value::Null
                } else {
                    let s = if self.float {
                        self.sum_f
                    } else {
                        self.sum_i as f64
                    };
                    Value::Float(s / self.non_null as f64)
                }
            }
            AggKind::Min => self.min.clone(),
            AggKind::Max => self.max.clone(),
        }
    }
}

/// Rewrite a bound expression for evaluation against a group's output row
/// `[group keys..., aggregate results...]`: group expressions become
/// positions, aggregates are registered and become positions, and any
/// other column reference is an error.
fn rewrite_agg(e: &Expr, groups: &[Expr], aggs: &mut Vec<Agg>) -> Result<Expr> {
    if let Some(i) = groups.iter().position(|g| g == e) {
        return Ok(Expr::Bound(i));
    }
    Ok(match e {
        Expr::Func { name, args, star } if is_aggregate(name) => {
            let kind = match name.as_str() {
                "COUNT" => AggKind::Count,
                "SUM" => AggKind::Sum,
                "MIN" => AggKind::Min,
                "MAX" => AggKind::Max,
                _ => AggKind::Avg,
            };
            if !*star && args.len() != 1 {
                return Err(invalid(format!("{name} takes one argument")));
            }
            if args.iter().any(|a| a.contains_aggregate()) {
                return Err(invalid("nested aggregates"));
            }
            aggs.push(Agg {
                kind,
                arg: if *star { None } else { Some(args[0].clone()) },
            });
            Expr::Bound(groups.len() + aggs.len() - 1)
        }
        Expr::Bound(_) => {
            return Err(invalid(
                "column must appear in GROUP BY or be used in an aggregate",
            ))
        }
        Expr::Literal(_) => e.clone(),
        Expr::Column { name, .. } => return Err(invalid(format!("unbound column {name}"))),
        Expr::Bin { op, left, right } => Expr::Bin {
            op: *op,
            left: Box::new(rewrite_agg(left, groups, aggs)?),
            right: Box::new(rewrite_agg(right, groups, aggs)?),
        },
        Expr::Not(x) => Expr::Not(Box::new(rewrite_agg(x, groups, aggs)?)),
        Expr::Neg(x) => Expr::Neg(Box::new(rewrite_agg(x, groups, aggs)?)),
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(rewrite_agg(expr, groups, aggs)?),
            negated: *negated,
        },
        Expr::Between { expr, low, high } => Expr::Between {
            expr: Box::new(rewrite_agg(expr, groups, aggs)?),
            low: Box::new(rewrite_agg(low, groups, aggs)?),
            high: Box::new(rewrite_agg(high, groups, aggs)?),
        },
        Expr::InList { expr, list } => Expr::InList {
            expr: Box::new(rewrite_agg(expr, groups, aggs)?),
            list: list
                .iter()
                .map(|x| rewrite_agg(x, groups, aggs))
                .collect::<Result<_>>()?,
        },
        Expr::Func { name, args, star } => Expr::Func {
            name: name.clone(),
            args: args
                .iter()
                .map(|x| rewrite_agg(x, groups, aggs))
                .collect::<Result<_>>()?,
            star: *star,
        },
    })
}

// ---- SELECT -------------------------------------------------------------------

fn expr_name(e: &Expr) -> String {
    match e {
        Expr::Column { name, .. } => name.clone(),
        Expr::Func { name, args, star } => {
            if *star {
                format!("{}(*)", name.to_lowercase())
            } else {
                format!(
                    "{}({})",
                    name.to_lowercase(),
                    args.iter().map(expr_name).collect::<Vec<_>>().join(", ")
                )
            }
        }
        Expr::Literal(v) => v.to_string(),
        _ => "expr".to_string(),
    }
}

struct Source {
    op: Box<dyn Op>,
    scope: Scope,
}

/// FROM ... JOIN ... with the WHERE pushed into the first table's access path.
fn build_source(txn: &mut Txn<'_>, sel: &Select) -> Result<Source> {
    let table = catalog::get_table(txn, &sel.from.name)?;
    let indexes = catalog::indexes_of(txn, &table)?;
    let label = sel.from.label().to_string();
    let mut scope = Scope::for_table(&label, &table);
    let bounds = collect_bounds(sel.where_.as_ref(), &scope, &label, &table);
    let access = plan_access(&table, &indexes, &bounds);
    let mut op: Box<dyn Op> = scan_op(&table, access);

    for j in &sel.joins {
        let inner = catalog::get_table(txn, &j.table.name)?;
        let inner_indexes = catalog::indexes_of(txn, &inner)?;
        let inner_label = j.table.label().to_string();
        if scope
            .cols
            .iter()
            .any(|(t, _)| t.eq_ignore_ascii_case(&inner_label))
        {
            return Err(invalid(format!(
                "duplicate table name {inner_label}; use an alias"
            )));
        }
        let inner_scope = Scope::for_table(&inner_label, &inner);
        let combined = scope.concat(&inner_scope);
        // ON conjuncts of the form inner.col = <outer expr> become probes.
        let mut conjuncts = Vec::new();
        split_and(&j.on, &mut conjuncts);
        let mut eq = Vec::new();
        let mut residual: Vec<Expr> = Vec::new();
        for c in conjuncts {
            let mut handled = false;
            if let Expr::Bin {
                op: BinOp::Eq,
                left,
                right,
            } = c
            {
                for (a, b) in [(left, right), (right, left)] {
                    if let Expr::Column { table: t, name } = &**a {
                        let is_inner = t
                            .as_deref()
                            .is_none_or(|t| t.eq_ignore_ascii_case(&inner_label))
                            && inner.column(name).is_some()
                            && (t.is_some() || scope.resolve(None, name).is_err());
                        if is_inner {
                            if let Ok(outer_expr) = bind(b, &scope) {
                                eq.push((inner.column(name).unwrap(), outer_expr));
                                handled = true;
                                break;
                            }
                        }
                    }
                }
            }
            if !handled {
                residual.push(bind(c, &combined)?);
            }
        }
        let residual = residual.into_iter().reduce(|a, b| Expr::Bin {
            op: BinOp::And,
            left: Box::new(a),
            right: Box::new(b),
        });
        let left = j.kind == JoinKind::Left;
        // An index nested loop only pays off if the equalities reach a
        // primary-key or index prefix of the inner table; the probe values
        // do not change which path the planner picks.
        let mut probe_bounds = vec![ColBounds::default(); inner.columns.len()];
        for (c, _) in &eq {
            probe_bounds[*c].eq = Some(Value::Null);
        }
        let indexed = !eq.is_empty()
            && !matches!(
                plan_access(&inner, &inner_indexes, &probe_bounds),
                Access::Full
            );
        op = if indexed {
            Box::new(NestedLoopJoin {
                outer: op,
                inner,
                inner_indexes,
                eq,
                residual,
                outer_width: scope.cols.len(),
                left,
                current: None,
                matches: VecDeque::new(),
            })
        } else {
            Box::new(HashJoin {
                outer: op,
                inner_types: inner.columns.iter().map(|c| c.ty).collect(),
                inner_width: inner.columns.len(),
                inner: Some(inner),
                eq,
                residual,
                outer_width: scope.cols.len(),
                left,
                map: HashMap::new(),
                current: None,
                matches: VecDeque::new(),
            })
        };
        scope = combined;
    }
    if let Some(w) = &sel.where_ {
        let pred = bind(w, &scope)?;
        op = Box::new(Filter { input: op, pred });
    }
    Ok(Source { op, scope })
}

pub fn select(txn: &mut Txn<'_>, sel: &Select) -> Result<QueryResult> {
    let Source { mut op, scope } = build_source(txn, sel)?;

    // Expand `*` into column references.
    let mut items: Vec<(Expr, String)> = Vec::new();
    for it in &sel.items {
        match it {
            SelectItem::Star(t) => {
                for (label, name) in &scope.cols {
                    if t.as_deref().is_none_or(|t| t.eq_ignore_ascii_case(label)) {
                        items.push((
                            Expr::Column {
                                table: Some(label.clone()),
                                name: name.clone(),
                            },
                            name.clone(),
                        ));
                    }
                }
            }
            SelectItem::Expr { expr, alias } => {
                items.push((
                    expr.clone(),
                    alias.clone().unwrap_or_else(|| expr_name(expr)),
                ));
            }
        }
    }
    let columns: Vec<String> = items.iter().map(|(_, n)| n.clone()).collect();
    let aggregate = !sel.group_by.is_empty() || items.iter().any(|(e, _)| e.contains_aggregate());

    // ORDER BY may name an output alias or position; otherwise it is an
    // expression over the input (or, when aggregating, over the groups).
    let resolve_order = |e: &Expr| -> Option<usize> {
        match e {
            Expr::Column { table: None, name } => {
                columns
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(name))
                    .filter(|_| {
                        // Prefer the alias only when it is not also an input column.
                        scope.resolve(None, name).is_err() || aggregate
                    })
            }
            Expr::Literal(Value::Int(i)) if *i >= 1 && (*i as usize) <= columns.len() => {
                Some(*i as usize - 1)
            }
            _ => None,
        }
    };

    let mut rows: Vec<Row>;
    let mut out_exprs: Vec<Expr>;
    let mut order: Vec<(Expr, bool, bool)> = Vec::new(); // (expr, asc, over_output)

    if aggregate {
        let groups: Vec<Expr> = sel
            .group_by
            .iter()
            .map(|g| bind(g, &scope))
            .collect::<Result<_>>()?;
        let mut aggs = Vec::new();
        out_exprs = Vec::new();
        for (e, _) in &items {
            let b = bind(e, &scope)?;
            out_exprs.push(rewrite_agg(&b, &groups, &mut aggs)?);
        }
        for o in &sel.order_by {
            if let Some(i) = resolve_order(&o.expr) {
                order.push((Expr::Bound(i), o.asc, true));
            } else {
                let b = bind(&o.expr, &scope)?;
                order.push((rewrite_agg(&b, &groups, &mut aggs)?, o.asc, false));
            }
        }
        let mut states: BTreeMap<Vec<u8>, (Row, Vec<AggState>)> = BTreeMap::new();
        while let Some(row) = op.next(txn)? {
            let keys: Vec<Value> = groups
                .iter()
                .map(|g| eval(g, &row))
                .collect::<Result<_>>()?;
            let mut kb = Vec::new();
            for k in &keys {
                encode_eq_key(&mut kb, k);
            }
            let entry = states
                .entry(kb)
                .or_insert_with(|| (keys.clone(), vec![AggState::default(); aggs.len()]));
            for (st, a) in entry.1.iter_mut().zip(&aggs) {
                match &a.arg {
                    None => st.add(None),
                    Some(e) => st.add(Some(&eval(e, &row)?)),
                }
            }
        }
        if states.is_empty() && groups.is_empty() {
            states.insert(
                Vec::new(),
                (Vec::new(), vec![AggState::default(); aggs.len()]),
            );
        }
        rows = states
            .into_values()
            .map(|(mut keys, sts)| {
                for (st, a) in sts.iter().zip(&aggs) {
                    keys.push(st.result(a.kind, a.arg.is_none()));
                }
                keys
            })
            .collect();
    } else {
        out_exprs = items
            .iter()
            .map(|(e, _)| bind(e, &scope))
            .collect::<Result<_>>()?;
        for o in &sel.order_by {
            if let Some(i) = resolve_order(&o.expr) {
                order.push((Expr::Bound(i), o.asc, true));
            } else {
                order.push((bind(&o.expr, &scope)?, o.asc, false));
            }
        }
        if order.is_empty() {
            if let Some(l) = sel.limit {
                op = Box::new(Limit {
                    input: op,
                    skip: sel.offset.unwrap_or(0),
                    remaining: l,
                });
            }
        }
        rows = Vec::new();
        while let Some(r) = op.next(txn)? {
            rows.push(r);
        }
    }

    // Project, carrying sort keys alongside, then sort, then slice.
    let mut projected: Vec<(Row, Vec<Value>)> = Vec::with_capacity(rows.len());
    for r in rows.drain(..) {
        let out: Row = out_exprs
            .iter()
            .map(|e| eval(e, &r))
            .collect::<Result<_>>()?;
        let keys: Vec<Value> = order
            .iter()
            .map(|(e, _, over_output)| eval(e, if *over_output { &out } else { &r }))
            .collect::<Result<_>>()?;
        projected.push((out, keys));
    }
    if !order.is_empty() {
        projected.sort_by(|a, b| {
            for (i, (_, asc, _)) in order.iter().enumerate() {
                let o = total_cmp(&a.1[i], &b.1[i]);
                if o != Ordering::Equal {
                    return if *asc { o } else { o.reverse() };
                }
            }
            Ordering::Equal
        });
    }
    let mut out: Vec<Row> = projected.into_iter().map(|(r, _)| r).collect();
    if aggregate || !order.is_empty() {
        let skip = sel.offset.unwrap_or(0) as usize;
        if skip > 0 {
            out = out.into_iter().skip(skip).collect();
        }
        if let Some(l) = sel.limit {
            out.truncate(l as usize);
        }
    }
    Ok(QueryResult {
        columns,
        rows: out,
        affected: 0,
    })
}

// ---- DDL ------------------------------------------------------------------------

pub fn create_table(
    txn: &mut Txn<'_>,
    name: &str,
    defs: &[ColumnDef],
    pk: &[String],
) -> Result<QueryResult> {
    if catalog::table_exists(txn, name)? {
        return Err(invalid(format!("table {name} already exists")));
    }
    if pk.is_empty() {
        return Err(invalid("a table needs a PRIMARY KEY"));
    }
    let mut columns = Vec::new();
    for d in defs {
        if columns
            .iter()
            .any(|c: &catalog::Column| c.name.eq_ignore_ascii_case(&d.name))
        {
            return Err(invalid(format!("duplicate column {}", d.name)));
        }
        let in_pk = pk.iter().any(|p| p.eq_ignore_ascii_case(&d.name));
        columns.push(catalog::Column {
            name: d.name.clone(),
            ty: d.ty,
            nullable: !(d.not_null || in_pk),
            default: column_default(d)?,
        });
    }
    let mut pk_pos = Vec::new();
    for p in pk {
        let i = columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(p))
            .ok_or_else(|| invalid(format!("primary key column {p} does not exist")))?;
        if pk_pos.contains(&i) {
            return Err(invalid(format!("duplicate primary key column {p}")));
        }
        pk_pos.push(i);
    }
    let t = Table {
        id: catalog::next_id(txn)?,
        name: name.to_string(),
        columns,
        pk: pk_pos,
        indexes: Vec::new(),
        v1_values: None,
    };
    catalog::put_table(txn, &t)?;
    Ok(QueryResult::default())
}

fn delete_range(txn: &mut Txn<'_>, prefix: &[u8]) -> Result<u64> {
    let end = catalog::prefix_end(prefix);
    let keys: Vec<Vec<u8>> = txn
        .scan(Some(prefix), end_bound(&end))?
        .map(|kv| kv.map(|(k, _)| k))
        .collect::<Result<_>>()?;
    let n = keys.len() as u64;
    for k in keys {
        txn.delete(&k);
    }
    Ok(n)
}

pub fn drop_table(txn: &mut Txn<'_>, name: &str) -> Result<QueryResult> {
    let t = catalog::get_table(txn, name)?;
    for ix in catalog::indexes_of(txn, &t)? {
        delete_range(txn, &ix.key_prefix())?;
        catalog::delete_index(txn, &ix.name);
    }
    let n = delete_range(txn, &t.key_prefix())?;
    catalog::delete_table(txn, name);
    Ok(QueryResult {
        affected: n,
        ..Default::default()
    })
}

/// Validate and register a new index on `table` in state `state`; the
/// caller fills it. Returns the table (with the index listed) and the index.
pub(crate) fn register_index(
    txn: &mut Txn<'_>,
    name: &str,
    table: &str,
    columns: &[String],
    unique: bool,
    state: catalog::IndexState,
) -> Result<(Table, Index)> {
    if catalog::index_exists(txn, name)? {
        return Err(invalid(format!("index {name} already exists")));
    }
    let mut t = catalog::get_table(txn, table)?;
    let cols: Vec<usize> = columns
        .iter()
        .map(|c| {
            t.column(c)
                .ok_or_else(|| invalid(format!("unknown column {c}")))
        })
        .collect::<Result<_>>()?;
    let ix = Index {
        id: catalog::next_id(txn)?,
        name: name.to_string(),
        table: t.name.clone(),
        columns: cols,
        unique,
        state,
    };
    catalog::put_index(txn, &ix)?;
    t.indexes.push(ix.name.clone());
    catalog::put_table(txn, &t)?;
    Ok((t, ix))
}

/// Blocking `CREATE INDEX` inside one transaction: register the index as
/// public and fill it from this transaction's snapshot. Used inside an
/// explicit `BEGIN`; a standalone statement uses the online build in
/// `sql::online`, which does not miss rows committed concurrently.
pub fn create_index(
    txn: &mut Txn<'_>,
    name: &str,
    table: &str,
    columns: &[String],
    unique: bool,
) -> Result<QueryResult> {
    let (t, ix) = register_index(
        txn,
        name,
        table,
        columns,
        unique,
        catalog::IndexState::Public,
    )?;
    // Build from the existing rows.
    let mut scan = TableScan::new(t.clone(), Access::Full);
    let mut n = 0;
    let mut last: Option<Vec<u8>> = None;
    while let Some(row) = scan.next(txn)? {
        let k = ix.key(&t, &row);
        if unique {
            let p = ix.prefix_for(
                &ix.columns
                    .iter()
                    .map(|&c| row[c].clone())
                    .collect::<Vec<_>>(),
            );
            if ix.columns.iter().all(|&c| !row[c].is_null())
                && last.as_deref() == Some(p.as_slice())
            {
                return Err(invalid(format!("unique index {name} violated")));
            }
            last = Some(p);
        }
        txn.put(&k, b"");
        n += 1;
    }
    Ok(QueryResult {
        affected: n,
        ..Default::default()
    })
}

/// Evaluate a column's `DEFAULT` to its stored form (a one-value tuple),
/// or `None` for no default / `DEFAULT NULL`.
fn column_default(d: &ColumnDef) -> Result<Option<Vec<u8>>> {
    let Some(e) = &d.default else { return Ok(None) };
    let v = eval(e, &[])
        .map_err(|_| invalid(format!("DEFAULT for {} must be a constant", d.name)))?
        .coerce(d.ty)?;
    Ok(if v.is_null() {
        None
    } else {
        Some(encode_tuple(&[v]))
    })
}

/// `ALTER TABLE t ADD COLUMN`: a catalog change only. Rows already stored
/// hold fewer values and read the default (`decode_row`), so the statement
/// takes the same time on an empty table and a billion-row one.
pub fn add_column(txn: &mut Txn<'_>, table: &str, d: &ColumnDef) -> Result<QueryResult> {
    let mut t = catalog::get_table(txn, table)?;
    if d.primary_key {
        return Err(invalid("cannot add a primary key column".to_string()));
    }
    if t.column(&d.name).is_some() {
        return Err(invalid(format!("duplicate column {}", d.name)));
    }
    let default = column_default(d)?;
    if d.not_null && default.is_none() {
        return Err(invalid(format!(
            "NOT NULL column {} needs a non-NULL DEFAULT",
            d.name
        )));
    }
    // Format-1 tuples carry no value count; pin the count they were
    // written with before the first column is added.
    if t.v1_values.is_none() {
        t.v1_values = Some(t.non_pk().len());
    }
    t.columns.push(catalog::Column {
        name: d.name.clone(),
        ty: d.ty,
        nullable: !d.not_null,
        default,
    });
    catalog::put_table(txn, &t)?;
    Ok(QueryResult::default())
}

pub fn drop_index(txn: &mut Txn<'_>, name: &str) -> Result<QueryResult> {
    let ix = catalog::get_index(txn, name)?;
    let mut t = catalog::get_table(txn, &ix.table)?;
    delete_range(txn, &ix.key_prefix())?;
    t.indexes.retain(|n| !n.eq_ignore_ascii_case(name));
    catalog::put_table(txn, &t)?;
    catalog::delete_index(txn, name);
    Ok(QueryResult::default())
}

// ---- DML ------------------------------------------------------------------------

fn check_row(t: &Table, row: &mut [Value]) -> Result<()> {
    for (i, c) in t.columns.iter().enumerate() {
        let v = std::mem::take(&mut row[i]);
        let v = v.coerce(c.ty)?;
        if v.is_null() && !c.nullable {
            return Err(invalid(format!("column {} is NOT NULL", c.name)));
        }
        row[i] = v;
    }
    Ok(())
}

pub(crate) fn unique_violation(
    txn: &mut Txn<'_>,
    t: &Table,
    ix: &Index,
    row: &[Value],
    except_pk: Option<&[u8]>,
) -> Result<bool> {
    if !ix.unique || ix.columns.iter().any(|&c| row[c].is_null()) {
        return Ok(false);
    }
    let vals: Vec<Value> = ix.columns.iter().map(|&c| row[c].clone()).collect();
    let p = ix.prefix_for(&vals);
    let e = catalog::prefix_end(&p);
    for kv in txn.scan(Some(&p), end_bound(&e))? {
        let (k, _) = kv?;
        // The entry's trailing bytes are the owning row's encoded pk.
        let mut pos = p.len();
        let mut pk = Vec::new();
        for &c in &t.pk {
            pk.push(decode_key(&k, &mut pos, t.columns[c].ty)?);
        }
        let rk = t.key_for(&pk);
        if except_pk != Some(rk.as_slice()) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn insert_row(txn: &mut Txn<'_>, t: &Table, indexes: &[Index], mut row: Row) -> Result<()> {
    check_row(t, &mut row)?;
    let rk = t.row_key(&row);
    if txn.get(&rk)?.is_some() {
        return Err(invalid(format!("duplicate primary key in {}", t.name)));
    }
    for ix in indexes {
        if unique_violation(txn, t, ix, &row, None)? {
            return Err(invalid(format!("unique index {} violated", ix.name)));
        }
    }
    txn.put(&rk, &encode_row_value(t, &row));
    for ix in indexes {
        txn.put(&ix.key(t, &row), b"");
    }
    Ok(())
}

fn delete_row(txn: &mut Txn<'_>, t: &Table, indexes: &[Index], row: &[Value]) {
    txn.delete(&t.row_key(row));
    for ix in indexes {
        txn.delete(&ix.key(t, row));
    }
}

pub fn insert(
    txn: &mut Txn<'_>,
    table: &str,
    columns: Option<&[String]>,
    rows: &[Vec<Expr>],
) -> Result<QueryResult> {
    let t = catalog::get_table(txn, table)?;
    let indexes = catalog::indexes_of(txn, &t)?;
    let positions: Vec<usize> = match columns {
        Some(cols) => cols
            .iter()
            .map(|c| {
                t.column(c)
                    .ok_or_else(|| invalid(format!("unknown column {c}")))
            })
            .collect::<Result<_>>()?,
        None => (0..t.columns.len()).collect(),
    };
    let mut n = 0;
    for r in rows {
        if r.len() != positions.len() {
            return Err(invalid(format!(
                "INSERT has {} values for {} columns",
                r.len(),
                positions.len()
            )));
        }
        let mut row = (0..t.columns.len())
            .map(|i| t.default_of(i))
            .collect::<Result<Vec<_>>>()?;
        for (p, e) in positions.iter().zip(r) {
            row[*p] = eval(e, &[])?;
        }
        insert_row(txn, &t, &indexes, row)?;
        n += 1;
    }
    Ok(QueryResult {
        affected: n,
        ..Default::default()
    })
}

/// Rows of `table` matching `where_`, materialised (the statement then
/// mutates the same keys it scanned).
fn matching_rows(
    txn: &mut Txn<'_>,
    t: &Table,
    indexes: &[Index],
    where_: Option<&Expr>,
) -> Result<Vec<Row>> {
    let scope = Scope::for_table(&t.name, t);
    let bounds = collect_bounds(where_, &scope, &t.name, t);
    let access = plan_access(t, indexes, &bounds);
    let mut op = scan_op(t, access);
    if let Some(w) = where_ {
        op = Box::new(Filter {
            input: op,
            pred: bind(w, &scope)?,
        });
    }
    let mut out = Vec::new();
    while let Some(r) = op.next(txn)? {
        out.push(r);
    }
    Ok(out)
}

pub fn update(
    txn: &mut Txn<'_>,
    table: &str,
    sets: &[(String, Expr)],
    where_: Option<&Expr>,
) -> Result<QueryResult> {
    let t = catalog::get_table(txn, table)?;
    let indexes = catalog::indexes_of(txn, &t)?;
    let scope = Scope::for_table(&t.name, &t);
    let bound: Vec<(usize, Expr)> = sets
        .iter()
        .map(|(c, e)| {
            Ok((
                t.column(c)
                    .ok_or_else(|| invalid(format!("unknown column {c}")))?,
                bind(e, &scope)?,
            ))
        })
        .collect::<Result<_>>()?;
    let rows = matching_rows(txn, &t, &indexes, where_)?;
    let n = rows.len() as u64;
    for old in rows {
        let mut new = old.clone();
        for (c, e) in &bound {
            new[*c] = eval(e, &old)?;
        }
        check_row(&t, &mut new)?;
        let old_key = t.row_key(&old);
        let new_key = t.row_key(&new);
        if new_key != old_key {
            delete_row(txn, &t, &indexes, &old);
            insert_row(txn, &t, &indexes, new)?;
            continue;
        }
        for ix in &indexes {
            let ok = ix.key(&t, &old);
            let nk = ix.key(&t, &new);
            if ok != nk {
                if unique_violation(txn, &t, ix, &new, Some(&old_key))? {
                    return Err(invalid(format!("unique index {} violated", ix.name)));
                }
                txn.delete(&ok);
                txn.put(&nk, b"");
            }
        }
        txn.put(&old_key, &encode_row_value(&t, &new));
    }
    Ok(QueryResult {
        affected: n,
        ..Default::default()
    })
}

pub fn delete(txn: &mut Txn<'_>, table: &str, where_: Option<&Expr>) -> Result<QueryResult> {
    let t = catalog::get_table(txn, table)?;
    let indexes = catalog::indexes_of(txn, &t)?;
    let rows = matching_rows(txn, &t, &indexes, where_)?;
    let n = rows.len() as u64;
    for r in rows {
        delete_row(txn, &t, &indexes, &r);
    }
    Ok(QueryResult {
        affected: n,
        ..Default::default()
    })
}

pub fn show_tables(txn: &mut Txn<'_>) -> Result<QueryResult> {
    Ok(QueryResult {
        columns: vec!["table".into()],
        rows: catalog::list_tables(txn)?
            .into_iter()
            .map(|n| vec![Value::Text(n)])
            .collect(),
        affected: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::parse;

    fn table() -> (Table, Vec<Index>) {
        let col = |n: &str, ty| catalog::Column {
            name: n.into(),
            ty,
            nullable: true,
            default: None,
        };
        let t = Table {
            id: 7,
            name: "t".into(),
            columns: vec![
                col("a", Type::Text),
                col("b", Type::Int),
                col("c", Type::Int),
            ],
            pk: vec![0, 1],
            indexes: vec!["t_c".into()],
            v1_values: None,
        };
        let ix = Index {
            id: 8,
            name: "t_c".into(),
            table: "t".into(),
            columns: vec![2],
            unique: false,
            state: catalog::IndexState::Public,
        };
        (t, vec![ix])
    }

    fn access_for(where_: &str) -> Access {
        let (t, ixs) = table();
        let Stmt::Select(sel) = parse(&format!("SELECT * FROM t WHERE {where_}"))
            .unwrap()
            .remove(0)
        else {
            panic!()
        };
        let scope = Scope::for_table("t", &t);
        let b = collect_bounds(sel.where_.as_ref(), &scope, "t", &t);
        plan_access(&t, &ixs, &b)
    }

    #[test]
    fn planner_picks_the_access_path() {
        assert!(matches!(access_for("a = 'x' AND b = 3"), Access::Point(_)));
        assert!(matches!(access_for("a = 'x' AND b > 3"), Access::Range(..)));
        assert!(matches!(access_for("a = 'x'"), Access::Range(..)));
        assert!(matches!(access_for("a >= 'm'"), Access::Range(..)));
        assert!(matches!(access_for("c = 5"), Access::IndexRange(..)));
        assert!(matches!(
            access_for("c BETWEEN 1 AND 4"),
            Access::IndexRange(..)
        ));
        // pk equality on the leading column beats an index range.
        assert!(matches!(access_for("a = 'x' AND c > 1"), Access::Range(..)));
        // An index equality beats a pk range.
        assert!(matches!(
            access_for("a > 'x' AND c = 1"),
            Access::IndexRange(..)
        ));
        // OR is not split into ranges; non-leading pk column alone is no help.
        assert!(matches!(access_for("a = 'x' OR a = 'y'"), Access::Full));
        assert!(matches!(access_for("b = 3"), Access::Full));
        assert!(matches!(access_for("c + 1 = 5"), Access::Full));
    }

    /// The join operators a statement's plan holds, outermost first.
    fn joins_of(db: &crate::Db, sql: &str) -> Vec<&'static str> {
        let Stmt::Select(sel) = parse(sql).unwrap().remove(0) else {
            panic!()
        };
        let mut txn = db.begin();
        let source = build_source(&mut txn, &sel).unwrap();
        let mut out = Vec::new();
        source.op.joins(&mut out);
        out
    }

    #[test]
    fn planner_picks_the_join_operator() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::Db::open(dir.path(), crate::Options::small_for_tests()).unwrap();
        let mut s = crate::sql::Session::new(&db);
        s.execute(
            "CREATE TABLE o (id INT PRIMARY KEY, k INT, v INT);
             CREATE TABLE i (id INT PRIMARY KEY, k INT, v INT);
             CREATE TABLE p (a INT, b INT, v INT, PRIMARY KEY (a, b));
             CREATE INDEX i_k ON i (k)",
        )
        .unwrap();
        let on = |cond: &str| joins_of(&db, &format!("SELECT * FROM o JOIN i ON {cond}"));
        // The equality reaches the inner table's primary key or an index.
        assert_eq!(on("i.id = o.k"), ["index nested loop"]);
        assert_eq!(on("i.k = o.k"), ["index nested loop"]);
        assert_eq!(on("o.k = i.k AND i.v > 1"), ["index nested loop"]);
        // It does not: no index on v, no equality at all, or an equality
        // on an expression over the inner column.
        assert_eq!(on("i.v = o.v"), ["hash"]);
        assert_eq!(on("i.v > o.v"), ["hash"]);
        assert_eq!(on("i.k + 1 = o.k"), ["hash"]);
        // A composite key: its leading column gives a range, its second
        // column alone gives nothing.
        let onp = |cond: &str| joins_of(&db, &format!("SELECT * FROM o JOIN p ON {cond}"));
        assert_eq!(onp("p.a = o.k"), ["index nested loop"]);
        assert_eq!(onp("p.b = o.k"), ["hash"]);
        // LEFT JOIN takes the same paths, and a WHERE on top changes nothing.
        assert_eq!(
            joins_of(
                &db,
                "SELECT * FROM o LEFT JOIN i ON i.v = o.v WHERE o.id > 0"
            ),
            ["hash"]
        );
        assert_eq!(
            joins_of(
                &db,
                "SELECT * FROM o LEFT JOIN i ON i.k = o.k WHERE o.id > 0"
            ),
            ["index nested loop"]
        );
        // Two joins, outermost first.
        assert_eq!(
            joins_of(
                &db,
                "SELECT * FROM o JOIN i ON i.v = o.v JOIN p ON p.a = i.k"
            ),
            ["index nested loop", "hash"]
        );
    }

    #[test]
    fn point_key_is_the_row_key() {
        let (t, _) = table();
        let Access::Point(k) = access_for("b = 3 AND a = 'x'") else {
            panic!()
        };
        assert_eq!(
            k,
            t.row_key(&[Value::Text("x".into()), Value::Int(3), Value::Null])
        );
    }
}
