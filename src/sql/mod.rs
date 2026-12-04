//! A SQL subset over the engine: tables and secondary indexes as
//! order-preserving key encodings, a recursive-descent parser, and a
//! Volcano-style executor where every statement runs in one MVCC
//! transaction. Scope and encodings are in `docs/sql.md`.
//!
//! ```no_run
//! # use lsm::{Db, Options};
//! let db = Db::open("/tmp/sqldb", Options::default()).unwrap();
//! let mut s = lsm::sql::Session::new(&db);
//! s.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").unwrap();
//! s.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two')").unwrap();
//! let r = s.query("SELECT v FROM t WHERE id = 2").unwrap();
//! assert_eq!(r.rows[0][0].to_string(), "two");
//! ```

pub mod ast;
pub mod catalog;
pub mod exec;
pub mod lexer;
pub mod online;
pub mod parser;
pub mod value;

pub use exec::QueryResult;
pub use value::{Type, Value};

use crate::db::Db;
use crate::error::{Error, Result};
use crate::txn::{Txn, TxnOptions};
use ast::Stmt;

/// One client's connection: runs statements, each in its own transaction
/// unless `BEGIN` opened one that `COMMIT`/`ROLLBACK` will close.
pub struct Session<'db> {
    db: &'db Db,
    txn: Option<Txn<'db>>,
    /// Isolation for the transactions this session opens.
    pub serializable: bool,
    /// Batch size and barrier timeout of online `CREATE INDEX`.
    pub online: online::OnlineOptions,
    /// What the last online `CREATE INDEX` did.
    pub last_online: Option<online::OnlineReport>,
}

impl<'db> Session<'db> {
    pub fn new(db: &'db Db) -> Session<'db> {
        Session {
            db,
            txn: None,
            serializable: false,
            online: online::OnlineOptions::default(),
            last_online: None,
        }
    }

    pub fn in_transaction(&self) -> bool {
        self.txn.is_some()
    }

    fn begin(&self) -> Txn<'db> {
        self.db.begin_with(TxnOptions {
            serializable: self.serializable,
        })
    }

    /// Run every statement in `sql`; one result per statement.
    pub fn execute(&mut self, sql: &str) -> Result<Vec<QueryResult>> {
        let stmts = parser::parse(sql)?;
        let mut out = Vec::with_capacity(stmts.len());
        for s in &stmts {
            out.push(self.run(s)?);
        }
        Ok(out)
    }

    /// Run `sql` and return the last statement's result.
    pub fn query(&mut self, sql: &str) -> Result<QueryResult> {
        self.execute(sql)?
            .pop()
            .ok_or_else(|| Error::InvalidArgument("empty statement".into()))
    }

    fn run(&mut self, s: &Stmt) -> Result<QueryResult> {
        match s {
            Stmt::Begin => {
                if self.txn.is_some() {
                    return Err(Error::InvalidArgument("already in a transaction".into()));
                }
                self.txn = Some(self.begin());
                Ok(QueryResult::default())
            }
            Stmt::Commit => match self.txn.take() {
                Some(t) => t.commit().map(|_| QueryResult::default()),
                None => Err(Error::InvalidArgument("no transaction to commit".into())),
            },
            Stmt::Rollback => {
                self.txn.take();
                Ok(QueryResult::default())
            }
            // Outside an explicit transaction an index is built online:
            // other sessions keep writing and none of their rows is missed.
            Stmt::CreateIndex {
                name,
                table,
                columns,
                unique,
            } if self.txn.is_none() => {
                let (r, report) =
                    online::create_index(self.db, name, table, columns, *unique, &self.online)?;
                self.last_online = Some(report);
                Ok(r)
            }
            _ => {
                if let Some(txn) = self.txn.as_mut() {
                    // A failed statement leaves the transaction as it was.
                    let saved = txn.save_writes();
                    match run_in(txn, s) {
                        Ok(r) => Ok(r),
                        Err(e) => {
                            txn.restore_writes(saved);
                            Err(e)
                        }
                    }
                } else {
                    let mut txn = self.begin();
                    let r = run_in(&mut txn, s)?;
                    txn.commit()?;
                    Ok(r)
                }
            }
        }
    }
}

/// Run one statement inside `txn`.
pub fn run_in(txn: &mut Txn<'_>, s: &Stmt) -> Result<QueryResult> {
    match s {
        Stmt::CreateTable { name, columns, pk } => exec::create_table(txn, name, columns, pk),
        Stmt::DropTable { name } => exec::drop_table(txn, name),
        Stmt::CreateIndex {
            name,
            table,
            columns,
            unique,
        } => exec::create_index(txn, name, table, columns, *unique),
        Stmt::DropIndex { name } => exec::drop_index(txn, name),
        Stmt::AddColumn { table, column } => exec::add_column(txn, table, column),
        Stmt::Insert {
            table,
            columns,
            rows,
        } => exec::insert(txn, table, columns.as_deref(), rows),
        Stmt::Update {
            table,
            sets,
            where_,
        } => exec::update(txn, table, sets, where_.as_ref()),
        Stmt::Delete { table, where_ } => exec::delete(txn, table, where_.as_ref()),
        Stmt::Select(sel) => exec::select(txn, sel),
        Stmt::ShowTables => exec::show_tables(txn),
        Stmt::Begin | Stmt::Commit | Stmt::Rollback => Err(Error::InvalidArgument(
            "transaction control inside run_in".into(),
        )),
    }
}
