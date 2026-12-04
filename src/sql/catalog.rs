//! Tables and indexes, stored as JSON under reserved engine keys:
//! `c/t/<name>` and `c/i/<name>`, with `c/next` holding the next object id.
//! Row keys are `t/<table id:4B BE>/<encoded pk>`; index keys are
//! `i/<index id:4B BE>/<encoded columns>/<encoded pk>` with an empty value.

use super::value::{encode_key, Type, Value};
use crate::error::{Error, Result};
use crate::txn::Txn;
use serde::{Deserialize, Serialize};

pub const TABLE_PREFIX: &[u8] = b"t/";
pub const INDEX_PREFIX: &[u8] = b"i/";
const CAT_TABLE: &[u8] = b"c/t/";
const CAT_INDEX: &[u8] = b"c/i/";
const CAT_NEXT: &[u8] = b"c/next";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub ty: Type,
    pub nullable: bool,
    /// Value for rows written before this column was added (`ALTER TABLE
    /// ... ADD ... DEFAULT`), as a one-value tuple; `None` means NULL.
    #[serde(default)]
    pub default: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Table {
    pub id: u32,
    pub name: String,
    pub columns: Vec<Column>,
    /// Column positions forming the primary key, in key order.
    pub pk: Vec<usize>,
    pub indexes: Vec<String>,
    /// Non-key value count of tuples in format 1 (no count of their own),
    /// recorded by the first `ALTER TABLE`; `None` until then.
    #[serde(default)]
    pub v1_values: Option<usize>,
}

/// Lifecycle of an index built online (F1's states, minus delete-only:
/// an index is only ever added here, and DROP INDEX is one transaction).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexState {
    /// Maintained by every write, not used by the planner, while existing
    /// rows are backfilled.
    WriteOnly,
    /// Complete: maintained and used for reads.
    #[default]
    Public,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Index {
    pub id: u32,
    pub name: String,
    pub table: String,
    /// Column positions in the table, in key order.
    pub columns: Vec<usize>,
    pub unique: bool,
    #[serde(default)]
    pub state: IndexState,
}

impl Table {
    pub fn column(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    }

    /// Value of column `i` in a row written before it existed.
    pub fn default_of(&self, i: usize) -> Result<Value> {
        match &self.columns[i].default {
            None => Ok(Value::Null),
            Some(b) => Ok(super::value::decode_tuple(b, &[self.columns[i].ty])?.remove(0)),
        }
    }

    pub fn types(&self) -> Vec<Type> {
        self.columns.iter().map(|c| c.ty).collect()
    }

    pub fn non_pk(&self) -> Vec<usize> {
        (0..self.columns.len())
            .filter(|i| !self.pk.contains(i))
            .collect()
    }

    pub fn key_prefix(&self) -> Vec<u8> {
        let mut k = TABLE_PREFIX.to_vec();
        k.extend_from_slice(&self.id.to_be_bytes());
        k
    }

    /// Row key for a full row.
    pub fn row_key(&self, row: &[Value]) -> Vec<u8> {
        let mut k = self.key_prefix();
        for &i in &self.pk {
            encode_key(&mut k, &row[i]);
        }
        k
    }

    /// Row key for given pk values (prefix if fewer than all pk columns).
    pub fn key_for(&self, pk_values: &[Value]) -> Vec<u8> {
        let mut k = self.key_prefix();
        for v in pk_values {
            encode_key(&mut k, v);
        }
        k
    }
}

impl Index {
    pub fn key_prefix(&self) -> Vec<u8> {
        let mut k = INDEX_PREFIX.to_vec();
        k.extend_from_slice(&self.id.to_be_bytes());
        k
    }

    /// Full index key for `row` of `table`.
    pub fn key(&self, table: &Table, row: &[Value]) -> Vec<u8> {
        let mut k = self.key_prefix();
        for &i in &self.columns {
            encode_key(&mut k, &row[i]);
        }
        for &i in &table.pk {
            encode_key(&mut k, &row[i]);
        }
        k
    }

    /// Prefix covering every row with these leading column values.
    pub fn prefix_for(&self, values: &[Value]) -> Vec<u8> {
        let mut k = self.key_prefix();
        for v in values {
            encode_key(&mut k, v);
        }
        k
    }
}

/// Smallest key greater than every key starting with `prefix`.
pub fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut e = prefix.to_vec();
    while let Some(last) = e.pop() {
        if last < 0xff {
            e.push(last + 1);
            return e;
        }
    }
    // All 0xff: no upper bound; callers treat empty as unbounded.
    Vec::new()
}

fn cat_key(prefix: &[u8], name: &str) -> Vec<u8> {
    let mut k = prefix.to_vec();
    k.extend_from_slice(name.to_ascii_lowercase().as_bytes());
    k
}

pub fn get_table(txn: &mut Txn<'_>, name: &str) -> Result<Table> {
    match txn.get(&cat_key(CAT_TABLE, name))? {
        Some(v) => {
            serde_json::from_slice(&v).map_err(|e| Error::Corruption(format!("catalog: {e}")))
        }
        None => Err(Error::InvalidArgument(format!("no such table: {name}"))),
    }
}

pub fn table_exists(txn: &mut Txn<'_>, name: &str) -> Result<bool> {
    Ok(txn.get(&cat_key(CAT_TABLE, name))?.is_some())
}

pub fn put_table(txn: &mut Txn<'_>, t: &Table) -> Result<()> {
    txn.put(
        &cat_key(CAT_TABLE, &t.name),
        &serde_json::to_vec(t).unwrap(),
    );
    Ok(())
}

pub fn delete_table(txn: &mut Txn<'_>, name: &str) {
    txn.delete(&cat_key(CAT_TABLE, name));
}

pub fn get_index(txn: &mut Txn<'_>, name: &str) -> Result<Index> {
    match txn.get(&cat_key(CAT_INDEX, name))? {
        Some(v) => {
            serde_json::from_slice(&v).map_err(|e| Error::Corruption(format!("catalog: {e}")))
        }
        None => Err(Error::InvalidArgument(format!("no such index: {name}"))),
    }
}

pub fn index_exists(txn: &mut Txn<'_>, name: &str) -> Result<bool> {
    Ok(txn.get(&cat_key(CAT_INDEX, name))?.is_some())
}

pub fn put_index(txn: &mut Txn<'_>, i: &Index) -> Result<()> {
    txn.put(
        &cat_key(CAT_INDEX, &i.name),
        &serde_json::to_vec(i).unwrap(),
    );
    Ok(())
}

pub fn delete_index(txn: &mut Txn<'_>, name: &str) {
    txn.delete(&cat_key(CAT_INDEX, name));
}

/// Every index of `table`, loaded.
pub fn indexes_of(txn: &mut Txn<'_>, table: &Table) -> Result<Vec<Index>> {
    table.indexes.iter().map(|n| get_index(txn, n)).collect()
}

pub fn next_id(txn: &mut Txn<'_>) -> Result<u32> {
    let cur = txn
        .get(CAT_NEXT)?
        .map(|v| u32::from_le_bytes(v[..4].try_into().unwrap()))
        .unwrap_or(1);
    txn.put(CAT_NEXT, &(cur + 1).to_le_bytes());
    Ok(cur)
}

/// Names of all tables (for `SHOW TABLES` and the CLI).
pub fn list_tables(txn: &mut Txn<'_>) -> Result<Vec<String>> {
    let end = prefix_end(CAT_TABLE);
    let mut out = Vec::new();
    for kv in txn.scan(Some(CAT_TABLE), Some(&end))? {
        let (_, v) = kv?;
        let t: Table =
            serde_json::from_slice(&v).map_err(|e| Error::Corruption(format!("catalog: {e}")))?;
        out.push(t.name);
    }
    Ok(out)
}
