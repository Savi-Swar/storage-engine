//! Recursive-descent parser: tokens to [`Stmt`]s.

use super::ast::*;
use super::lexer::{lex, Token};
use super::value::{Type, Value};
use crate::error::{Error, Result};

pub fn parse(src: &str) -> Result<Vec<Stmt>> {
    let toks = lex(src)?;
    let mut p = Parser { toks, pos: 0 };
    let mut out = Vec::new();
    loop {
        while p.eat_sym(";") {}
        if p.peek() == &Token::Eof {
            break;
        }
        out.push(p.statement()?);
        if !p.eat_sym(";") && p.peek() != &Token::Eof {
            return Err(p.err("expected ';' or end of input"));
        }
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> &Token {
        &self.toks[self.pos]
    }

    fn peek_at(&self, n: usize) -> &Token {
        self.toks.get(self.pos + n).unwrap_or(&Token::Eof)
    }

    fn next(&mut self) -> Token {
        let t = self.toks[self.pos].clone();
        if self.pos < self.toks.len() - 1 {
            self.pos += 1;
        }
        t
    }

    fn err(&self, msg: &str) -> Error {
        Error::InvalidArgument(format!("syntax error: {msg}, found {:?}", self.peek()))
    }

    fn eat_sym(&mut self, s: &str) -> bool {
        if matches!(self.peek(), Token::Sym(x) if *x == s) {
            self.next();
            true
        } else {
            false
        }
    }

    fn expect_sym(&mut self, s: &str) -> Result<()> {
        if self.eat_sym(s) {
            Ok(())
        } else {
            Err(self.err(&format!("expected '{s}'")))
        }
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek().is_kw(kw) {
            self.next();
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(self.err(&format!("expected {kw}")))
        }
    }

    fn ident(&mut self) -> Result<String> {
        match self.next() {
            Token::Ident(s) => Ok(s),
            _ => {
                self.pos -= 1;
                Err(self.err("expected identifier"))
            }
        }
    }

    /// `AS name`, or a bare identifier that is not a keyword.
    fn alias(&mut self) -> Result<Option<String>> {
        let explicit = self.eat_kw("AS");
        if explicit || matches!(self.peek(), Token::Ident(s) if !is_reserved(s)) {
            Ok(Some(self.ident()?))
        } else {
            Ok(None)
        }
    }

    fn ident_list(&mut self) -> Result<Vec<String>> {
        self.expect_sym("(")?;
        let mut v = vec![self.ident()?];
        while self.eat_sym(",") {
            v.push(self.ident()?);
        }
        self.expect_sym(")")?;
        Ok(v)
    }

    fn statement(&mut self) -> Result<Stmt> {
        if self.eat_kw("CREATE") {
            if self.eat_kw("TABLE") {
                return self.create_table();
            }
            let unique = self.eat_kw("UNIQUE");
            self.expect_kw("INDEX")?;
            let name = self.ident()?;
            self.expect_kw("ON")?;
            let table = self.ident()?;
            let columns = self.ident_list()?;
            return Ok(Stmt::CreateIndex {
                name,
                table,
                columns,
                unique,
            });
        }
        if self.eat_kw("ALTER") {
            self.expect_kw("TABLE")?;
            let table = self.ident()?;
            self.expect_kw("ADD")?;
            self.eat_kw("COLUMN");
            let column = self.column_def()?;
            return Ok(Stmt::AddColumn { table, column });
        }
        if self.eat_kw("DROP") {
            if self.eat_kw("TABLE") {
                return Ok(Stmt::DropTable {
                    name: self.ident()?,
                });
            }
            self.expect_kw("INDEX")?;
            return Ok(Stmt::DropIndex {
                name: self.ident()?,
            });
        }
        if self.eat_kw("INSERT") {
            self.expect_kw("INTO")?;
            let table = self.ident()?;
            let columns = if matches!(self.peek(), Token::Sym("(")) {
                Some(self.ident_list()?)
            } else {
                None
            };
            self.expect_kw("VALUES")?;
            let mut rows = vec![self.expr_tuple()?];
            while self.eat_sym(",") {
                rows.push(self.expr_tuple()?);
            }
            return Ok(Stmt::Insert {
                table,
                columns,
                rows,
            });
        }
        if self.eat_kw("UPDATE") {
            let table = self.ident()?;
            self.expect_kw("SET")?;
            let mut sets = Vec::new();
            loop {
                let col = self.ident()?;
                self.expect_sym("=")?;
                sets.push((col, self.expr()?));
                if !self.eat_sym(",") {
                    break;
                }
            }
            let where_ = if self.eat_kw("WHERE") {
                Some(self.expr()?)
            } else {
                None
            };
            return Ok(Stmt::Update {
                table,
                sets,
                where_,
            });
        }
        if self.eat_kw("DELETE") {
            self.expect_kw("FROM")?;
            let table = self.ident()?;
            let where_ = if self.eat_kw("WHERE") {
                Some(self.expr()?)
            } else {
                None
            };
            return Ok(Stmt::Delete { table, where_ });
        }
        if self.eat_kw("SELECT") {
            return Ok(Stmt::Select(self.select()?));
        }
        if self.eat_kw("BEGIN") || self.eat_kw("START") {
            self.eat_kw("TRANSACTION");
            return Ok(Stmt::Begin);
        }
        if self.eat_kw("COMMIT") {
            return Ok(Stmt::Commit);
        }
        if self.eat_kw("ROLLBACK") {
            return Ok(Stmt::Rollback);
        }
        if self.eat_kw("SHOW") {
            self.expect_kw("TABLES")?;
            return Ok(Stmt::ShowTables);
        }
        Err(self.err("expected a statement"))
    }

    /// `name TYPE [(n)] [NOT NULL | NULL | PRIMARY KEY | DEFAULT expr]...`
    fn column_def(&mut self) -> Result<ColumnDef> {
        let cname = self.ident()?;
        let tname = self.ident()?;
        let ty = Type::parse(&tname)
            .ok_or_else(|| Error::InvalidArgument(format!("unknown type {tname}")))?;
        // VARCHAR(n) and friends: accept and ignore the length.
        if self.eat_sym("(") {
            self.next();
            self.expect_sym(")")?;
        }
        let mut def = ColumnDef {
            name: cname,
            ty,
            not_null: false,
            primary_key: false,
            default: None,
        };
        loop {
            if self.eat_kw("NOT") {
                self.expect_kw("NULL")?;
                def.not_null = true;
            } else if self.eat_kw("PRIMARY") {
                self.expect_kw("KEY")?;
                def.primary_key = true;
            } else if self.eat_kw("DEFAULT") {
                def.default = Some(self.unary()?);
            } else if self.eat_kw("NULL") {
            } else {
                break;
            }
        }
        Ok(def)
    }

    fn create_table(&mut self) -> Result<Stmt> {
        let name = self.ident()?;
        self.expect_sym("(")?;
        let mut columns = Vec::new();
        let mut pk = Vec::new();
        loop {
            if self.eat_kw("PRIMARY") {
                self.expect_kw("KEY")?;
                pk = self.ident_list()?;
            } else {
                let def = self.column_def()?;
                columns.push(def);
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        self.expect_sym(")")?;
        if pk.is_empty() {
            pk = columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
        }
        Ok(Stmt::CreateTable { name, columns, pk })
    }

    fn select(&mut self) -> Result<Select> {
        let mut items = Vec::new();
        loop {
            if self.eat_sym("*") {
                items.push(SelectItem::Star(None));
            } else if matches!(self.peek(), Token::Ident(_))
                && matches!(self.peek_at(1), Token::Sym("."))
                && matches!(self.peek_at(2), Token::Sym("*"))
            {
                let t = self.ident()?;
                self.next();
                self.next();
                items.push(SelectItem::Star(Some(t)));
            } else {
                let expr = self.expr()?;
                let alias = self.alias()?;
                items.push(SelectItem::Expr { expr, alias });
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        self.expect_kw("FROM")?;
        let from = self.table_ref()?;
        let mut joins = Vec::new();
        loop {
            let kind = if self.eat_kw("LEFT") {
                self.eat_kw("OUTER");
                Some(JoinKind::Left)
            } else if self.eat_kw("INNER") {
                Some(JoinKind::Inner)
            } else {
                None
            };
            if self.eat_kw("JOIN") {
                let table = self.table_ref()?;
                self.expect_kw("ON")?;
                let on = self.expr()?;
                joins.push(Join {
                    kind: kind.unwrap_or(JoinKind::Inner),
                    table,
                    on,
                });
            } else if kind.is_some() {
                return Err(self.err("expected JOIN"));
            } else {
                break;
            }
        }
        let where_ = if self.eat_kw("WHERE") {
            Some(self.expr()?)
        } else {
            None
        };
        let mut group_by = Vec::new();
        if self.eat_kw("GROUP") {
            self.expect_kw("BY")?;
            group_by.push(self.expr()?);
            while self.eat_sym(",") {
                group_by.push(self.expr()?);
            }
        }
        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            loop {
                let expr = self.expr()?;
                let asc = if self.eat_kw("DESC") {
                    false
                } else {
                    self.eat_kw("ASC");
                    true
                };
                order_by.push(OrderBy { expr, asc });
                if !self.eat_sym(",") {
                    break;
                }
            }
        }
        let limit = if self.eat_kw("LIMIT") {
            Some(self.uint()?)
        } else {
            None
        };
        let offset = if self.eat_kw("OFFSET") {
            Some(self.uint()?)
        } else {
            None
        };
        Ok(Select {
            items,
            from,
            joins,
            where_,
            group_by,
            order_by,
            limit,
            offset,
        })
    }

    fn uint(&mut self) -> Result<u64> {
        match self.next() {
            Token::Int(i) if i >= 0 => Ok(i as u64),
            _ => {
                self.pos -= 1;
                Err(self.err("expected a non-negative integer"))
            }
        }
    }

    fn table_ref(&mut self) -> Result<TableRef> {
        let name = self.ident()?;
        let alias = self.alias()?;
        Ok(TableRef { name, alias })
    }

    fn expr_tuple(&mut self) -> Result<Vec<Expr>> {
        self.expect_sym("(")?;
        let mut v = vec![self.expr()?];
        while self.eat_sym(",") {
            v.push(self.expr()?);
        }
        self.expect_sym(")")?;
        Ok(v)
    }

    // Precedence: OR < AND < NOT < comparison/BETWEEN/IN/IS < + - < * / % < unary.
    pub fn expr(&mut self) -> Result<Expr> {
        self.or_expr()
    }

    fn or_expr(&mut self) -> Result<Expr> {
        let mut l = self.and_expr()?;
        while self.eat_kw("OR") {
            let r = self.and_expr()?;
            l = bin(BinOp::Or, l, r);
        }
        Ok(l)
    }

    fn and_expr(&mut self) -> Result<Expr> {
        let mut l = self.not_expr()?;
        while self.eat_kw("AND") {
            let r = self.not_expr()?;
            l = bin(BinOp::And, l, r);
        }
        Ok(l)
    }

    fn not_expr(&mut self) -> Result<Expr> {
        if self.eat_kw("NOT") {
            return Ok(Expr::Not(Box::new(self.not_expr()?)));
        }
        self.cmp_expr()
    }

    fn cmp_expr(&mut self) -> Result<Expr> {
        let l = self.add_expr()?;
        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            self.expect_kw("NULL")?;
            return Ok(Expr::IsNull {
                expr: Box::new(l),
                negated,
            });
        }
        let negated = self.peek().is_kw("NOT")
            && (self.peek_at(1).is_kw("BETWEEN") || self.peek_at(1).is_kw("IN"));
        if negated {
            self.next();
        }
        if self.eat_kw("BETWEEN") {
            let low = self.add_expr()?;
            self.expect_kw("AND")?;
            let high = self.add_expr()?;
            let e = Expr::Between {
                expr: Box::new(l),
                low: Box::new(low),
                high: Box::new(high),
            };
            return Ok(if negated { Expr::Not(Box::new(e)) } else { e });
        }
        if self.eat_kw("IN") {
            let list = self.expr_tuple()?;
            let e = Expr::InList {
                expr: Box::new(l),
                list,
            };
            return Ok(if negated { Expr::Not(Box::new(e)) } else { e });
        }
        let op = match self.peek() {
            Token::Sym("=") => BinOp::Eq,
            Token::Sym("<>") => BinOp::Ne,
            Token::Sym("<") => BinOp::Lt,
            Token::Sym("<=") => BinOp::Le,
            Token::Sym(">") => BinOp::Gt,
            Token::Sym(">=") => BinOp::Ge,
            _ => return Ok(l),
        };
        self.next();
        let r = self.add_expr()?;
        Ok(bin(op, l, r))
    }

    fn add_expr(&mut self) -> Result<Expr> {
        let mut l = self.mul_expr()?;
        loop {
            let op = match self.peek() {
                Token::Sym("+") => BinOp::Add,
                Token::Sym("-") => BinOp::Sub,
                _ => return Ok(l),
            };
            self.next();
            let r = self.mul_expr()?;
            l = bin(op, l, r);
        }
    }

    fn mul_expr(&mut self) -> Result<Expr> {
        let mut l = self.unary()?;
        loop {
            let op = match self.peek() {
                Token::Sym("*") => BinOp::Mul,
                Token::Sym("/") => BinOp::Div,
                Token::Sym("%") => BinOp::Mod,
                _ => return Ok(l),
            };
            self.next();
            let r = self.unary()?;
            l = bin(op, l, r);
        }
    }

    fn unary(&mut self) -> Result<Expr> {
        if self.eat_sym("-") {
            return Ok(match self.unary()? {
                Expr::Literal(Value::Int(i)) => Expr::Literal(Value::Int(-i)),
                Expr::Literal(Value::Float(f)) => Expr::Literal(Value::Float(-f)),
                e => Expr::Neg(Box::new(e)),
            });
        }
        if self.eat_sym("+") {
            return self.unary();
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Expr> {
        match self.next() {
            Token::Int(i) => Ok(Expr::Literal(Value::Int(i))),
            Token::Float(f) => Ok(Expr::Literal(Value::Float(f))),
            Token::Str(s) => Ok(Expr::Literal(Value::Text(s))),
            Token::Sym("(") => {
                let e = self.expr()?;
                self.expect_sym(")")?;
                Ok(e)
            }
            Token::Ident(id) => {
                let up = id.to_ascii_uppercase();
                match up.as_str() {
                    "NULL" => return Ok(Expr::Literal(Value::Null)),
                    "TRUE" => return Ok(Expr::Literal(Value::Bool(true))),
                    "FALSE" => return Ok(Expr::Literal(Value::Bool(false))),
                    _ => {}
                }
                if self.eat_sym("(") {
                    if self.eat_sym("*") {
                        self.expect_sym(")")?;
                        return Ok(Expr::Func {
                            name: up,
                            args: vec![],
                            star: true,
                        });
                    }
                    let mut args = Vec::new();
                    if !self.eat_sym(")") {
                        args.push(self.expr()?);
                        while self.eat_sym(",") {
                            args.push(self.expr()?);
                        }
                        self.expect_sym(")")?;
                    }
                    return Ok(Expr::Func {
                        name: up,
                        args,
                        star: false,
                    });
                }
                if self.eat_sym(".") {
                    let col = self.ident()?;
                    return Ok(Expr::Column {
                        table: Some(id),
                        name: col,
                    });
                }
                Ok(Expr::Column {
                    table: None,
                    name: id,
                })
            }
            _ => {
                self.pos -= 1;
                Err(self.err("expected an expression"))
            }
        }
    }
}

fn bin(op: BinOp, l: Expr, r: Expr) -> Expr {
    Expr::Bin {
        op,
        left: Box::new(l),
        right: Box::new(r),
    }
}

fn is_reserved(s: &str) -> bool {
    matches!(
        s.to_ascii_uppercase().as_str(),
        "FROM"
            | "WHERE"
            | "GROUP"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "OUTER"
            | "ON"
            | "AND"
            | "OR"
            | "NOT"
            | "AS"
            | "SET"
            | "VALUES"
            | "INTO"
            | "ASC"
            | "DESC"
            | "BY"
            | "IS"
            | "IN"
            | "BETWEEN"
            | "NULL"
            | "HAVING"
            | "UNION"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_select_with_everything() {
        let stmts = parse(
            "SELECT t.a, COUNT(*) AS n, SUM(b) FROM tab t JOIN other o ON o.id = t.a \
             WHERE a >= 1 AND (b < 2.5 OR c IN ('x', 'y')) AND d BETWEEN 1 AND 3 AND e IS NOT NULL \
             GROUP BY t.a ORDER BY n DESC, t.a LIMIT 10 OFFSET 2;",
        )
        .unwrap();
        let Stmt::Select(s) = &stmts[0] else { panic!() };
        assert_eq!(s.items.len(), 3);
        assert_eq!(s.joins.len(), 1);
        assert_eq!(s.group_by.len(), 1);
        assert_eq!(s.order_by.len(), 2);
        assert!(!s.order_by[0].asc);
        assert_eq!(s.limit, Some(10));
        assert_eq!(s.offset, Some(2));
        assert!(
            s.items[1].clone()
                == SelectItem::Expr {
                    expr: Expr::Func {
                        name: "COUNT".into(),
                        args: vec![],
                        star: true
                    },
                    alias: Some("n".into()),
                }
        );
    }

    #[test]
    fn parses_ddl_and_dml() {
        let stmts = parse(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT NOT NULL, w FLOAT); \
             CREATE UNIQUE INDEX t_name ON t (name); \
             INSERT INTO t (id, name) VALUES (1, 'a''b'), (2, 'c'); \
             UPDATE t SET w = w * 2, name = 'z' WHERE id = 1; \
             DELETE FROM t WHERE id <> 2; DROP TABLE t; BEGIN; COMMIT",
        )
        .unwrap();
        assert_eq!(stmts.len(), 8);
        let Stmt::CreateTable { pk, columns, .. } = &stmts[0] else {
            panic!()
        };
        assert_eq!(pk, &vec!["id".to_string()]);
        assert!(columns[1].not_null);
        let Stmt::Insert { rows, .. } = &stmts[2] else {
            panic!()
        };
        assert_eq!(rows[0][1], Expr::Literal(Value::Text("a'b".into())));
        assert_eq!(stmts[6], Stmt::Begin);
    }

    #[test]
    fn precedence() {
        let e = parse("SELECT 1 + 2 * 3 - -4 FROM t").unwrap();
        let Stmt::Select(s) = &e[0] else { panic!() };
        let SelectItem::Expr { expr, .. } = &s.items[0] else {
            panic!()
        };
        // ((1 + (2*3)) - (-4))
        match expr {
            Expr::Bin {
                op: BinOp::Sub,
                right,
                ..
            } => {
                assert_eq!(**right, Expr::Literal(Value::Int(-4)));
            }
            _ => panic!("{expr:?}"),
        }
        assert!(parse("SELECT FROM").is_err());
        assert!(parse("SELEC 1").is_err());
    }
}
