//! The SQL subset end to end on a real engine: DDL, DML, every SELECT
//! clause, inner and left joins (index nested loop and hash), secondary
//! and unique indexes, transactions and their conflicts, persistence
//! across reopen, and randomized differential tests against in-memory
//! models (one table; two tables joined).

use lsm::sql::{QueryResult, Session, Value};
use lsm::{Db, Options};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;

fn open() -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    (dir, db)
}

fn rows(r: &QueryResult) -> Vec<String> {
    r.rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn q(s: &mut Session<'_>, sql: &str) -> Vec<String> {
    rows(&s.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}")))
}

fn setup(s: &mut Session<'_>) {
    s.execute(
        "CREATE TABLE emp (id INT PRIMARY KEY, name TEXT NOT NULL, dept INT, salary FLOAT, hired TIMESTAMP);
         CREATE TABLE dept (id INT PRIMARY KEY, title TEXT);
         INSERT INTO dept VALUES (1, 'eng'), (2, 'ops'), (3, 'empty');
         INSERT INTO emp VALUES
           (1, 'ada', 1, 120.0, 100), (2, 'bob', 1, 100.0, 200), (3, 'cy', 2, 90.0, 300),
           (4, 'di', 2, NULL, 400), (5, 'ed', NULL, 50.0, 500), (6, 'flo', 1, 110.5, 600);",
    )
    .unwrap();
}

#[test]
fn select_clauses() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    setup(&mut s);
    assert_eq!(q(&mut s, "SELECT name FROM emp WHERE id = 3"), ["cy"]);
    assert_eq!(
        q(&mut s, "SELECT id FROM emp WHERE id >= 2 AND id < 5"),
        ["2", "3", "4"]
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM emp WHERE id BETWEEN 5 AND 9"),
        ["5", "6"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM emp WHERE name IN ('bob', 'flo', 'zed')"
        ),
        ["2", "6"]
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM emp WHERE NOT id IN (1, 2, 3)"),
        ["4", "5", "6"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM emp WHERE salary IS NULL OR dept IS NULL"
        ),
        ["4", "5"]
    );
    // NULL comparisons are unknown, so neither side of the OR matches.
    assert_eq!(
        q(&mut s, "SELECT id FROM emp WHERE dept = 2 OR dept <> 2"),
        ["1", "2", "3", "4", "6"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT name, salary * 2 AS dbl FROM emp WHERE id = 1"
        ),
        ["ada|240.0"]
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM emp ORDER BY salary DESC LIMIT 3"),
        ["1", "6", "2"]
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM emp ORDER BY dept, id DESC"),
        ["5", "6", "2", "1", "4", "3"]
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM emp ORDER BY id LIMIT 2 OFFSET 3"),
        ["4", "5"]
    );
    assert_eq!(q(&mut s, "SELECT id FROM emp LIMIT 2"), ["1", "2"]);
    assert_eq!(
        q(
            &mut s,
            "SELECT UPPER(name), LENGTH(name) FROM emp WHERE id = 6"
        ),
        ["FLO|3"]
    );
    let r = s.query("SELECT * FROM emp WHERE id = 4").unwrap();
    assert_eq!(r.columns, ["id", "name", "dept", "salary", "hired"]);
    assert_eq!(rows(&r), ["4|di|2|NULL|400"]);
}

#[test]
fn aggregates_and_group_by() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    setup(&mut s);
    assert_eq!(
        q(
            &mut s,
            "SELECT COUNT(*), COUNT(salary), SUM(dept), MIN(name), MAX(salary) FROM emp"
        ),
        ["6|5|7|ada|120.0"]
    );
    assert_eq!(
        q(&mut s, "SELECT AVG(salary) FROM emp WHERE dept = 1"),
        ["110.16666666666667"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT dept, COUNT(*) AS n, SUM(salary) FROM emp GROUP BY dept ORDER BY n DESC, dept"
        ),
        ["1|3|330.5", "2|2|90.0", "NULL|1|50.0"]
    );
    // Aggregates over an empty input: one row, COUNT 0, others NULL.
    assert_eq!(
        q(
            &mut s,
            "SELECT COUNT(*), SUM(salary), MAX(id) FROM emp WHERE id > 100"
        ),
        ["0|NULL|NULL"]
    );
    // ...but a GROUP BY over an empty input has no groups.
    assert!(q(
        &mut s,
        "SELECT dept, COUNT(*) FROM emp WHERE id > 100 GROUP BY dept"
    )
    .is_empty());
    assert_eq!(
        q(
            &mut s,
            "SELECT dept, MAX(salary) - MIN(salary) FROM emp WHERE dept IS NOT NULL GROUP BY dept"
        ),
        ["1|20.0", "2|0.0"]
    );
    let e = s
        .query("SELECT name, COUNT(*) FROM emp GROUP BY dept")
        .unwrap_err();
    assert!(e.to_string().contains("GROUP BY"), "{e}");
}

#[test]
fn joins() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    setup(&mut s);
    assert_eq!(
        q(
            &mut s,
            "SELECT e.name, d.title FROM emp e JOIN dept d ON d.id = e.dept ORDER BY e.name"
        ),
        ["ada|eng", "bob|eng", "cy|ops", "di|ops", "flo|eng"]
    );
    // Join through a secondary index on the inner side, extra ON predicate.
    s.execute("CREATE INDEX emp_dept ON emp (dept)").unwrap();
    assert_eq!(
        q(&mut s, "SELECT d.title, e.name FROM dept d JOIN emp e ON e.dept = d.id AND e.salary > 95 ORDER BY 1, 2"),
        ["eng|ada", "eng|bob", "eng|flo"]
    );
    assert_eq!(
        q(&mut s, "SELECT d.title, COUNT(*) FROM dept d JOIN emp e ON e.dept = d.id GROUP BY d.title ORDER BY d.title"),
        ["eng|3", "ops|2"]
    );
    // Self-join needs aliases.
    assert_eq!(
        q(
            &mut s,
            "SELECT a.name, b.name FROM emp a JOIN emp b ON b.id = a.id + 1 WHERE a.id >= 4"
        ),
        ["di|ed", "ed|flo"]
    );
    assert!(s
        .query("SELECT * FROM emp JOIN emp ON emp.id = emp.id")
        .is_err());
}

#[test]
fn indexes_update_delete() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    setup(&mut s);
    s.execute("CREATE UNIQUE INDEX emp_name ON emp (name); CREATE INDEX emp_sal ON emp (salary)")
        .unwrap();
    assert_eq!(q(&mut s, "SELECT id FROM emp WHERE name = 'cy'"), ["3"]);
    assert_eq!(
        q(&mut s, "SELECT id FROM emp WHERE salary > 100 ORDER BY id"),
        ["1", "6"]
    );
    let e = s
        .execute("INSERT INTO emp VALUES (7, 'ada', 1, 1.0, 1)")
        .unwrap_err();
    assert!(e.to_string().contains("unique"), "{e}");
    let e = s
        .execute("INSERT INTO emp VALUES (1, 'new', 1, 1.0, 1)")
        .unwrap_err();
    assert!(e.to_string().contains("duplicate primary key"), "{e}");
    let e = s.execute("INSERT INTO emp (id) VALUES (9)").unwrap_err();
    assert!(e.to_string().contains("NOT NULL"), "{e}");

    let r = s
        .query("UPDATE emp SET salary = salary + 10, name = UPPER(name) WHERE dept = 1")
        .unwrap();
    assert_eq!(r.affected, 3);
    assert_eq!(q(&mut s, "SELECT id FROM emp WHERE name = 'BOB'"), ["2"]);
    assert!(q(&mut s, "SELECT id FROM emp WHERE name = 'bob'").is_empty());
    assert_eq!(
        q(&mut s, "SELECT id FROM emp WHERE salary > 115 ORDER BY id"),
        ["1", "6"]
    );
    // Updating the primary key moves the row and its index entries.
    s.execute("UPDATE emp SET id = 60 WHERE id = 6").unwrap();
    assert_eq!(
        q(&mut s, "SELECT id, name FROM emp WHERE name = 'FLO'"),
        ["60|FLO"]
    );
    assert!(s
        .execute("UPDATE emp SET name = 'cy' WHERE id = 1")
        .is_err());

    let r = s
        .query("DELETE FROM emp WHERE salary < 100 OR salary IS NULL")
        .unwrap();
    assert_eq!(r.affected, 3);
    assert_eq!(q(&mut s, "SELECT id FROM emp"), ["1", "2", "60"]);
    assert!(q(&mut s, "SELECT id FROM emp WHERE name = 'cy'").is_empty());
    // The freed unique value can be reused.
    s.execute("INSERT INTO emp VALUES (3, 'cy', 2, 1.0, 1)")
        .unwrap();

    s.execute("DROP INDEX emp_name").unwrap();
    assert_eq!(q(&mut s, "SELECT id FROM emp WHERE name = 'cy'"), ["3"]);
    s.execute("DROP TABLE emp").unwrap();
    assert!(s.query("SELECT * FROM emp").is_err());
    assert_eq!(q(&mut s, "SHOW TABLES"), ["dept"]);
    // Nothing of emp is left in the engine (rows or index entries).
    let left = db.scan(Some(b"i/"), Some(b"i0")).unwrap().count();
    assert_eq!(left, 0);
}

#[test]
fn transactions_and_conflicts() {
    let (_d, db) = open();
    let mut a = Session::new(&db);
    let mut b = Session::new(&db);
    a.execute("CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL); INSERT INTO acct VALUES (1, 100), (2, 100)").unwrap();

    a.execute("BEGIN; UPDATE acct SET bal = bal - 30 WHERE id = 1; UPDATE acct SET bal = bal + 30 WHERE id = 2").unwrap();
    // Not visible outside until commit.
    assert_eq!(
        q(&mut b, "SELECT bal FROM acct ORDER BY id"),
        ["100", "100"]
    );
    assert_eq!(q(&mut a, "SELECT SUM(bal) FROM acct"), ["200"]);
    // A failed statement inside the transaction leaves earlier ones intact.
    assert!(a.execute("INSERT INTO acct VALUES (1, 5)").is_err());
    assert!(a.in_transaction());
    a.execute("COMMIT").unwrap();
    assert_eq!(q(&mut b, "SELECT bal FROM acct ORDER BY id"), ["70", "130"]);

    // Two transactions write the same row: the second committer loses.
    a.execute("BEGIN; UPDATE acct SET bal = 0 WHERE id = 1")
        .unwrap();
    b.execute("BEGIN; UPDATE acct SET bal = 1 WHERE id = 1")
        .unwrap();
    a.execute("COMMIT").unwrap();
    let e = b.execute("COMMIT").unwrap_err();
    assert!(matches!(e, lsm::Error::Conflict), "{e}");
    assert_eq!(q(&mut a, "SELECT bal FROM acct WHERE id = 1"), ["0"]);

    // Rollback discards.
    a.execute("BEGIN; DELETE FROM acct; ROLLBACK").unwrap();
    assert_eq!(q(&mut a, "SELECT COUNT(*) FROM acct"), ["2"]);

    // Write skew: under SI both commit; under serializable one aborts.
    for serializable in [false, true] {
        a.execute("UPDATE acct SET bal = 50").unwrap();
        a.serializable = serializable;
        b.serializable = serializable;
        // Constraint: total >= 0. Each withdraws 60 after checking the total.
        a.execute("BEGIN").unwrap();
        b.execute("BEGIN").unwrap();
        assert_eq!(q(&mut a, "SELECT SUM(bal) FROM acct"), ["100"]);
        assert_eq!(q(&mut b, "SELECT SUM(bal) FROM acct"), ["100"]);
        a.execute("UPDATE acct SET bal = bal - 60 WHERE id = 1")
            .unwrap();
        b.execute("UPDATE acct SET bal = bal - 60 WHERE id = 2")
            .unwrap();
        let ra = a.execute("COMMIT");
        let rb = b.execute("COMMIT");
        if serializable {
            assert!(ra.is_ok() && rb.is_err(), "serializable must abort one");
            assert_eq!(q(&mut a, "SELECT SUM(bal) FROM acct"), ["40"]);
        } else {
            assert!(ra.is_ok() && rb.is_ok(), "SI allows write skew");
            assert_eq!(q(&mut a, "SELECT SUM(bal) FROM acct"), ["-20"]);
        }
    }
}

#[test]
fn survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
        let mut s = Session::new(&db);
        setup(&mut s);
        s.execute("CREATE INDEX emp_dept ON emp (dept)").unwrap();
    }
    let db = Db::open(dir.path(), Options::small_for_tests()).unwrap();
    let mut s = Session::new(&db);
    assert_eq!(
        q(&mut s, "SELECT name FROM emp WHERE dept = 2 ORDER BY name"),
        ["cy", "di"]
    );
    s.execute("CREATE TABLE later (k TEXT PRIMARY KEY)")
        .unwrap();
    assert_eq!(q(&mut s, "SHOW TABLES"), ["dept", "emp", "later"]);
}

#[test]
fn composite_keys_and_types() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    s.execute(
        "CREATE TABLE ticks (sym TEXT, ts TIMESTAMP, px FLOAT, qty INT, live BOOL, raw BYTES, PRIMARY KEY (sym, ts));
         INSERT INTO ticks VALUES
           ('AMZN', 3, 220.5, 10, true, 'a'), ('AMZN', 1, 220.0, 5, false, NULL),
           ('AAPL', 2, 190.25, 7, true, 'b'), ('AMZN', 2, -1.5, 1, true, NULL), ('MSFT', 1, 400.0, 3, false, 'c')",
    )
    .unwrap();
    // A primary-key prefix plus a range on the second key column.
    assert_eq!(
        q(
            &mut s,
            "SELECT ts, px FROM ticks WHERE sym = 'AMZN' AND ts >= 2"
        ),
        ["2|-1.5", "3|220.5"]
    );
    assert_eq!(
        q(&mut s, "SELECT sym, ts FROM ticks WHERE sym < 'AMZN'"),
        ["AAPL|2"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT sym, COUNT(*), SUM(qty), AVG(px) FROM ticks GROUP BY sym"
        ),
        [
            "AAPL|1|7|190.25",
            "AMZN|3|16|146.33333333333334",
            "MSFT|1|3|400.0"
        ]
    );
    assert_eq!(
        q(&mut s, "SELECT raw FROM ticks WHERE live AND sym = 'AAPL'"),
        ["x'62'"]
    );
    assert_eq!(
        q(&mut s, "SELECT COUNT(*) FROM ticks WHERE raw IS NULL"),
        ["2"]
    );
    assert!(s
        .execute("INSERT INTO ticks VALUES ('X', 'notatime', 1.0, 1, true, NULL)")
        .is_err());
}

/// Random statements against the engine and an in-memory model of the same
/// table; every SELECT must agree. Covers point/range/index/full access
/// paths, updates that move index entries, and deletes.
#[test]
fn randomized_differential() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    s.execute("CREATE TABLE r (k INT PRIMARY KEY, a INT, b TEXT); CREATE INDEX r_a ON r (a)")
        .unwrap();
    let mut model: BTreeMap<i64, (Option<i64>, String)> = BTreeMap::new();
    let mut rng = StdRng::seed_from_u64(7);
    for step in 0..1500 {
        let k: i64 = rng.gen_range(0..60);
        let a: i64 = rng.gen_range(0..8);
        match rng.gen_range(0..10) {
            0..=3 => {
                let b = format!("s{}", rng.gen_range(0..1000));
                let a_sql = if rng.gen_bool(0.1) {
                    "NULL".to_string()
                } else {
                    a.to_string()
                };
                let r = s.execute(&format!("INSERT INTO r VALUES ({k}, {a_sql}, '{b}')"));
                if let std::collections::btree_map::Entry::Vacant(e) = model.entry(k) {
                    r.unwrap();
                    e.insert((if a_sql == "NULL" { None } else { Some(a) }, b));
                } else {
                    assert!(r.is_err(), "step {step}: duplicate insert accepted");
                }
            }
            4 | 5 => {
                let n = s
                    .query(&format!("UPDATE r SET a = a + 1 WHERE a = {a}"))
                    .unwrap()
                    .affected;
                let mut m = 0;
                for v in model.values_mut() {
                    if v.0 == Some(a) {
                        v.0 = Some(a + 1);
                        m += 1;
                    }
                }
                assert_eq!(n, m, "step {step}: update count");
            }
            6 => {
                let n = s
                    .query(&format!("DELETE FROM r WHERE k >= {k} AND k < {}", k + 5))
                    .unwrap()
                    .affected;
                let before = model.len();
                model.retain(|kk, _| !(*kk >= k && *kk < k + 5));
                assert_eq!(
                    n as usize,
                    before - model.len(),
                    "step {step}: delete count"
                );
            }
            _ => {
                let (sql, want): (String, Vec<String>) = match rng.gen_range(0..4) {
                    0 => (
                        format!("SELECT k, b FROM r WHERE k = {k}"),
                        model
                            .get(&k)
                            .map(|v| format!("{k}|{}", v.1))
                            .into_iter()
                            .collect(),
                    ),
                    1 => (
                        format!("SELECT k FROM r WHERE k BETWEEN {k} AND {}", k + 9),
                        model
                            .range(k..=k + 9)
                            .map(|(kk, _)| kk.to_string())
                            .collect(),
                    ),
                    2 => (
                        format!("SELECT k FROM r WHERE a = {a} ORDER BY k"),
                        model
                            .iter()
                            .filter(|(_, v)| v.0 == Some(a))
                            .map(|(kk, _)| kk.to_string())
                            .collect(),
                    ),
                    _ => {
                        let mut groups: BTreeMap<Option<i64>, i64> = BTreeMap::new();
                        for v in model.values() {
                            *groups.entry(v.0).or_default() += 1;
                        }
                        (
                            "SELECT a, COUNT(*) FROM r GROUP BY a".into(),
                            groups
                                .into_iter()
                                .map(|(g, n)| {
                                    format!(
                                        "{}|{n}",
                                        g.map(|x| x.to_string()).unwrap_or("NULL".into())
                                    )
                                })
                                .collect(),
                        )
                    }
                };
                assert_eq!(q(&mut s, &sql), want, "step {step}: {sql}");
            }
        }
    }
    let n = q(&mut s, "SELECT COUNT(*) FROM r");
    assert_eq!(n, [model.len().to_string()]);
    let _ = Value::Null;
}

#[test]
fn outer_and_hash_joins() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    setup(&mut s);
    // LEFT JOIN probing the inner primary key (index nested loop); ed's
    // NULL dept matches nothing and is padded.
    assert_eq!(
        q(
            &mut s,
            "SELECT e.name, d.title FROM emp e LEFT JOIN dept d ON d.id = e.dept ORDER BY e.name"
        ),
        ["ada|eng", "bob|eng", "cy|ops", "di|ops", "ed|NULL", "flo|eng"]
    );
    // emp.dept has no index yet: hash join. 'empty' has no employees.
    let by_dept =
        "SELECT d.title, e.name FROM dept d LEFT OUTER JOIN emp e ON e.dept = d.id ORDER BY 1, 2";
    let want = [
        "empty|NULL",
        "eng|ada",
        "eng|bob",
        "eng|flo",
        "ops|cy",
        "ops|di",
    ];
    assert_eq!(q(&mut s, by_dept), want);
    // An ON residual keeps the left row (padded); WHERE filters after.
    assert_eq!(
        q(&mut s, "SELECT d.title, e.name FROM dept d LEFT JOIN emp e ON e.dept = d.id AND e.salary > 100 ORDER BY 1, 2"),
        ["empty|NULL", "eng|ada", "eng|flo", "ops|NULL"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT d.title FROM dept d LEFT JOIN emp e ON e.dept = d.id WHERE e.name IS NULL"
        ),
        ["empty"]
    );
    // Hash join on a computed float key.
    assert_eq!(
        q(
            &mut s,
            "SELECT a.name, b.name FROM emp a JOIN emp b ON b.salary = a.salary + 10"
        ),
        ["cy|bob"]
    );
    // The same LEFT JOIN through a secondary index gives the same rows.
    s.execute("CREATE INDEX emp_dept ON emp (dept)").unwrap();
    assert_eq!(q(&mut s, by_dept), want);
    // A probe value is coerced to the inner column's type to find its
    // bucket, and then compared as it is: TEXT never equals BYTES, so the
    // bucket 'ab' finds must not match. The same join through an index
    // (index nested loop) agrees.
    s.execute(
        "CREATE TABLE raw (id INT PRIMARY KEY, b BYTES);
         CREATE TABLE txt (id INT PRIMARY KEY, t TEXT);
         INSERT INTO raw VALUES (1, 'ab'), (2, 'cd');
         INSERT INTO txt VALUES (1, 'ab'), (2, 'zz');",
    )
    .unwrap();
    let mixed = "SELECT t.id, r.id FROM txt t LEFT JOIN raw r ON r.b = t.t ORDER BY 1";
    assert_eq!(q(&mut s, mixed), ["1|NULL", "2|NULL"]);
    s.execute("CREATE INDEX raw_b ON raw (b)").unwrap();
    assert_eq!(q(&mut s, mixed), ["1|NULL", "2|NULL"]);
    // -0.0 equals 0.0: a hash join on FLOAT keys finds one from the other,
    // and so does the same join through an index.
    s.execute(
        "CREATE TABLE fa (id INT PRIMARY KEY, x FLOAT);
         CREATE TABLE fb (id INT PRIMARY KEY, y FLOAT);
         INSERT INTO fa VALUES (1, 0.0), (2, 1.5), (3, -0.0);
         INSERT INTO fb VALUES (1, -0.0), (2, 1.5);",
    )
    .unwrap();
    let zeros = "SELECT a.id, b.id FROM fa a LEFT JOIN fb b ON b.y = a.x ORDER BY 1";
    assert_eq!(q(&mut s, zeros), ["1|1", "2|2", "3|1"]);
    s.execute("CREATE INDEX fb_y ON fb (y)").unwrap();
    assert_eq!(q(&mut s, zeros), ["1|1", "2|2", "3|1"]);
    assert_eq!(q(&mut s, "SELECT id FROM fb WHERE y = 0.0"), ["1"]);
    assert_eq!(q(&mut s, "SELECT id FROM fb WHERE y = -0.0"), ["1"]);
    // A FLOAT column does not keep the sign of zero.
    assert_eq!(q(&mut s, "SELECT y FROM fb WHERE id = 1"), ["0.0"]);
    // No equality in ON: the inner table is read once, each row checked.
    assert_eq!(
        q(
            &mut s,
            "SELECT d.title, e.name FROM dept d LEFT JOIN emp e ON e.salary > 115 ORDER BY 1"
        ),
        ["empty|ada", "eng|ada", "ops|ada"]
    );
    // LEFT then INNER in one statement.
    assert_eq!(
        q(&mut s, "SELECT e.name, d.title, m.name FROM emp e LEFT JOIN dept d ON d.id = e.dept JOIN emp m ON m.id = e.id + 1 ORDER BY 1"),
        ["ada|eng|bob", "bob|eng|cy", "cy|ops|di", "di|ops|ed", "ed|NULL|flo"]
    );
    assert!(s
        .query("SELECT * FROM emp LEFT dept ON dept.id = emp.dept")
        .is_err());
}

/// A join key of two numeric types: 1.0 equals 1 whichever side is the
/// FLOAT, with the inner table read through a hash join, a secondary index
/// or its primary key.
#[test]
fn a_join_matches_int_against_float() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    s.execute(
        "CREATE TABLE fa (id INT PRIMARY KEY, f FLOAT);
         CREATE TABLE ib (id INT PRIMARY KEY, n INT);
         INSERT INTO fa VALUES (1, 1.0), (2, 2.5), (3, 2.0), (4, NULL);
         INSERT INTO ib VALUES (10, 1), (20, 2), (30, 3)",
    )
    .unwrap();
    // FLOAT probe, INT inner column.
    let f_into_i = "SELECT a.id, b.id FROM fa a JOIN ib b ON b.n = a.f ORDER BY 1";
    let f_into_i_left = "SELECT a.id, b.id FROM fa a LEFT JOIN ib b ON b.n = a.f ORDER BY 1";
    // INT probe, FLOAT inner column.
    let i_into_f = "SELECT b.id, a.id FROM ib b JOIN fa a ON a.f = b.n ORDER BY 1";
    // FLOAT probe, INT primary key.
    let f_into_pk = "SELECT a.id, b.id FROM fa a JOIN ib b ON b.id = a.f * 10 ORDER BY 1";
    let check = |s: &mut Session<'_>, what: &str| {
        assert_eq!(q(s, f_into_i), ["1|10", "3|20"], "{what}");
        assert_eq!(
            q(s, f_into_i_left),
            ["1|10", "2|NULL", "3|20", "4|NULL"],
            "{what}"
        );
        assert_eq!(q(s, i_into_f), ["10|1", "20|3"], "{what}");
        assert_eq!(q(s, f_into_pk), ["1|10", "3|20"], "{what}");
    };
    check(&mut s, "hash join");
    s.execute("CREATE INDEX ib_n ON ib (n); CREATE INDEX fa_f ON fa (f)")
        .unwrap();
    check(&mut s, "through the indexes");
}

/// The stored keys under `prefix`, read below the SQL layer.
fn raw_keys(db: &Db, prefix: &[u8]) -> Vec<Vec<u8>> {
    let mut end = prefix.to_vec();
    *end.last_mut().unwrap() += 1;
    db.scan(Some(prefix), Some(&end))
        .unwrap()
        .map(|kv| kv.unwrap().0)
        .collect()
}

/// Respell the 0.0 that ends `key` as -0.0, the way the key encoding
/// writes it (IEEE bits, every bit flipped for a negative).
fn with_negative_zero(key: &[u8]) -> Vec<u8> {
    let (head, zero) = key.split_at(key.len() - 8);
    assert_eq!(zero, [0x80, 0, 0, 0, 0, 0, 0, 0], "the key ends in 0.0");
    let mut k = head.to_vec();
    k.extend_from_slice(&[0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
    k
}

#[test]
fn float_zero_is_one_key() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    // Primary key: the second zero is a duplicate, whichever comes first.
    s.execute("CREATE TABLE z (x FLOAT PRIMARY KEY, n INT)")
        .unwrap();
    s.execute("INSERT INTO z VALUES (-0.0, 1)").unwrap();
    assert!(s.execute("INSERT INTO z VALUES (0.0, 2)").is_err());
    assert!(s.execute("INSERT INTO z VALUES (-0.0, 2)").is_err());
    assert_eq!(q(&mut s, "SELECT x, n FROM z WHERE x = 0.0"), ["0.0|1"]);
    assert_eq!(q(&mut s, "SELECT x, n FROM z WHERE x = -0.0"), ["0.0|1"]);
    assert_eq!(q(&mut s, "SELECT n FROM z WHERE x >= -0.0"), ["1"]);
    assert_eq!(
        q(&mut s, "SELECT n FROM z WHERE x BETWEEN -0.0 AND 1"),
        ["1"]
    );
    // An UPDATE that sets -0.0 keeps the row where it is.
    assert_eq!(s.query("UPDATE z SET x = -0.0, n = 3").unwrap().affected, 1);
    assert_eq!(q(&mut s, "SELECT x, n FROM z"), ["0.0|3"]);
    // Unique index: the same.
    s.execute(
        "CREATE TABLE u (id INT PRIMARY KEY, y FLOAT);
         CREATE UNIQUE INDEX u_y ON u (y);
         INSERT INTO u VALUES (1, 0.0)",
    )
    .unwrap();
    assert!(s.execute("INSERT INTO u VALUES (2, -0.0)").is_err());
    // A default of -0.0 is 0.0 too.
    s.execute("ALTER TABLE u ADD COLUMN d FLOAT DEFAULT -0.0")
        .unwrap();
    assert_eq!(q(&mut s, "SELECT d FROM u"), ["0.0"]);
    // Grouping on a computed value: 0.0 * 1.0 and 0.0 * -1.0 are one group.
    s.execute(
        "CREATE TABLE g (id INT PRIMARY KEY, a FLOAT, b FLOAT);
         INSERT INTO g VALUES (1, 0.0, 1.0), (2, 0.0, -1.0), (3, 2.0, 1.0)",
    )
    .unwrap();
    assert_eq!(
        q(&mut s, "SELECT COUNT(*) FROM g GROUP BY a * b ORDER BY 1"),
        ["1", "2"]
    );
}

/// A row whose key spells a FLOAT zero as -0.0 (written before -0.0 was
/// turned into 0.0 on the way in) is deleted and rewritten under the key it
/// has, not under the one its values would get today.
#[test]
fn a_row_stored_under_negative_zero_can_be_deleted_and_rewritten() {
    for by_update in [false, true] {
        let (_d, db) = open();
        let mut s = Session::new(&db);
        s.execute(
            "CREATE TABLE z (x FLOAT PRIMARY KEY, n INT);
             INSERT INTO z VALUES (0.0, 7)",
        )
        .unwrap();
        // Move the row to the -0.0 spelling of its key.
        let keys = raw_keys(&db, b"t/");
        assert_eq!(keys.len(), 1);
        let value = db.get(&keys[0]).unwrap().unwrap();
        let old_key = with_negative_zero(&keys[0]);
        db.delete(&keys[0]).unwrap();
        db.put(&old_key, &value).unwrap();
        assert_eq!(raw_keys(&db, b"t/"), std::slice::from_ref(&old_key));
        // A scan reads it, as -0.0; a primary-key lookup on zero does not
        // find it (docs/sql.md, "Row encoding").
        assert_eq!(q(&mut s, "SELECT x, n FROM z"), ["-0.0|7"]);
        assert_eq!(q(&mut s, "SELECT n FROM z WHERE n = 7"), ["7"]);
        assert!(q(&mut s, "SELECT n FROM z WHERE x = 0.0").is_empty());
        // A row with 0.0 can be inserted beside it: the duplicate check is
        // a lookup too. Deleting the old row by another column then takes
        // that row and leaves the new one.
        s.execute("INSERT INTO z VALUES (0.0, 8)").unwrap();
        assert_eq!(
            q(&mut s, "SELECT x, n FROM z ORDER BY n"),
            ["-0.0|7", "0.0|8"]
        );
        assert_eq!(s.query("DELETE FROM z WHERE n = 8").unwrap().affected, 1);
        assert_eq!(raw_keys(&db, b"t/"), std::slice::from_ref(&old_key));
        s.execute("INSERT INTO z VALUES (0.0, 8)").unwrap();
        assert_eq!(s.query("DELETE FROM z WHERE n = 7").unwrap().affected, 1);
        assert_eq!(q(&mut s, "SELECT x, n FROM z"), ["0.0|8"]);
        assert_eq!(raw_keys(&db, b"t/"), [keys[0].clone()]);
        // Put the old row back for the rest of the test.
        assert_eq!(s.query("DELETE FROM z WHERE n = 8").unwrap().affected, 1);
        db.put(&old_key, &value).unwrap();
        if by_update {
            // The rewrite moves it to the 0.0 key and leaves nothing behind.
            assert_eq!(s.query("UPDATE z SET n = 8").unwrap().affected, 1);
            assert_eq!(raw_keys(&db, b"t/"), [keys[0].clone()]);
            assert_eq!(q(&mut s, "SELECT x, n FROM z WHERE x = 0.0"), ["0.0|8"]);
        } else {
            assert_eq!(s.query("DELETE FROM z").unwrap().affected, 1);
            assert!(raw_keys(&db, b"t/").is_empty(), "the stored row is gone");
            assert!(q(&mut s, "SELECT n FROM z").is_empty());
        }
    }
}

/// The same for a FLOAT that is not in the primary key. A stored -0.0
/// joins with 0.0 through a hash join; an index built over it spells its
/// entry -0.0, and that entry goes when the row is deleted or rewritten.
#[test]
fn a_stored_negative_zero_joins_and_its_index_entry_goes_with_the_row() {
    const NEG_ZERO_KEY: [u8; 8] = [0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff];
    const ZERO_KEY: [u8; 8] = [0x80, 0, 0, 0, 0, 0, 0, 0];
    let holds = |k: &[u8], f: &[u8; 8]| k.windows(8).any(|w| w == f);
    for by_update in [false, true] {
        let (_d, db) = open();
        let mut s = Session::new(&db);
        s.execute(
            "CREATE TABLE fb (id INT PRIMARY KEY, y FLOAT);
             INSERT INTO fb VALUES (1, 0.0)",
        )
        .unwrap();
        // Respell the stored y as -0.0: the row value ends with the
        // FLOAT's eight little-endian bytes.
        let keys = raw_keys(&db, b"t/");
        assert_eq!(keys.len(), 1);
        let mut value = db.get(&keys[0]).unwrap().unwrap();
        let at = value.len() - 8;
        assert_eq!(value[at..], 0f64.to_le_bytes());
        value[at..].copy_from_slice(&(-0.0f64).to_le_bytes());
        db.put(&keys[0], &value).unwrap();
        assert_eq!(q(&mut s, "SELECT y FROM fb"), ["-0.0"]);

        s.execute(
            "CREATE TABLE fa (id INT PRIMARY KEY, x FLOAT);
             INSERT INTO fa VALUES (1, 0.0), (2, -0.0), (3, 1.5)",
        )
        .unwrap();
        // No index on fb.y yet: this is the hash join.
        let join = "SELECT a.id, b.id FROM fa a LEFT JOIN fb b ON b.y = a.x ORDER BY 1";
        assert_eq!(q(&mut s, join), ["1|1", "2|1", "3|NULL"]);
        assert_eq!(
            q(&mut s, "SELECT COUNT(*) FROM fa GROUP BY x ORDER BY 1"),
            ["1", "2"]
        );

        // The index is built from the stored value, so its entry says -0.0.
        s.execute("CREATE INDEX fb_y ON fb (y)").unwrap();
        let entries = raw_keys(&db, b"i/");
        assert_eq!(entries.len(), 1);
        assert!(holds(&entries[0], &NEG_ZERO_KEY), "{:02x?}", entries[0]);
        // A lookup on zero does not find that entry (docs/sql.md, "Row
        // encoding"); a scan finds the row.
        assert!(q(&mut s, "SELECT id FROM fb WHERE y = 0.0").is_empty());
        assert_eq!(
            q(&mut s, "SELECT id FROM fb WHERE id = 1 AND y = 0.0"),
            ["1"]
        );
        if by_update {
            assert_eq!(s.query("UPDATE fb SET y = y").unwrap().affected, 1);
            let entries = raw_keys(&db, b"i/");
            assert_eq!(entries.len(), 1, "the -0.0 entry is gone");
            assert!(holds(&entries[0], &ZERO_KEY), "{:02x?}", entries[0]);
            assert!(!holds(&entries[0], &NEG_ZERO_KEY));
            assert_eq!(q(&mut s, "SELECT id, y FROM fb WHERE y = 0.0"), ["1|0.0"]);
            assert_eq!(q(&mut s, join), ["1|1", "2|1", "3|NULL"]);
        } else {
            assert_eq!(s.query("DELETE FROM fb").unwrap().affected, 1);
            assert!(raw_keys(&db, b"i/").is_empty(), "the entry is gone");
            assert_eq!(q(&mut s, join), ["1|NULL", "2|NULL", "3|NULL"]);
        }
    }
}

type JoinRow = (i64, Option<i64>, Option<i64>);

fn eq(x: Option<i64>, y: Option<i64>) -> bool {
    matches!((x, y), (Some(a), Some(b)) if a == b)
}

fn gt(x: Option<i64>, y: Option<i64>) -> bool {
    matches!((x, y), (Some(a), Some(b)) if a > b)
}

/// Nested-loop join over the model with SQL semantics (a comparison with
/// NULL is not true), returning `left.k|right.k` (or `|NULL`) sorted.
fn model_join(
    l: &BTreeMap<i64, (Option<i64>, Option<i64>)>,
    r: &BTreeMap<i64, (Option<i64>, Option<i64>)>,
    on: impl Fn(JoinRow, JoinRow) -> bool,
    outer: bool,
) -> Vec<String> {
    let mut out = Vec::new();
    for (&lk, &(la, lb)) in l {
        let mut hit = false;
        for (&rk, &(ra, rc)) in r {
            if on((lk, la, lb), (rk, ra, rc)) {
                out.push(format!("{lk}|{rk}"));
                hit = true;
            }
        }
        if outer && !hit {
            out.push(format!("{lk}|NULL"));
        }
    }
    out.sort();
    out
}

/// Random inner and left joins against a model, over two tables with NULL
/// keys, deletes and duplicates. The index on `r.a` appears halfway, so
/// the same queries run first as hash joins and then as index nested loops;
/// `r.c` never has an index and `r.k` is the primary key.
#[test]
fn randomized_join_differential() {
    let (_d, db) = open();
    let mut s = Session::new(&db);
    s.execute(
        "CREATE TABLE l (k INT PRIMARY KEY, a INT, b INT); CREATE TABLE r (k INT PRIMARY KEY, a INT, c INT)",
    )
    .unwrap();
    let mut ml: BTreeMap<i64, (Option<i64>, Option<i64>)> = BTreeMap::new();
    let mut mr: BTreeMap<i64, (Option<i64>, Option<i64>)> = BTreeMap::new();
    let mut rng = StdRng::seed_from_u64(11);
    let sql_of = |v: Option<i64>| v.map(|x| x.to_string()).unwrap_or_else(|| "NULL".into());
    for step in 0..900 {
        if step == 450 {
            s.execute("CREATE INDEX r_a ON r (a)").unwrap();
        }
        let k: i64 = rng.gen_range(0..40);
        let on_l = rng.gen_bool(0.5);
        let (name, model) = if on_l { ("l", &mut ml) } else { ("r", &mut mr) };
        match rng.gen_range(0..8) {
            0..=2 => {
                if let std::collections::btree_map::Entry::Vacant(slot) = model.entry(k) {
                    let x = (!rng.gen_bool(0.15)).then(|| rng.gen_range(0..6));
                    let y = (!rng.gen_bool(0.15)).then(|| rng.gen_range(0..6));
                    s.execute(&format!(
                        "INSERT INTO {name} VALUES ({k}, {}, {})",
                        sql_of(x),
                        sql_of(y)
                    ))
                    .unwrap();
                    slot.insert((x, y));
                }
            }
            3 => {
                s.execute(&format!("DELETE FROM {name} WHERE k = {k}"))
                    .unwrap();
                model.remove(&k);
            }
            _ => {
                let (sql, want) = match rng.gen_range(0..7) {
                    0 => (
                        "SELECT l.k, r.k FROM l JOIN r ON r.a = l.a",
                        model_join(&ml, &mr, |x, y| eq(y.1, x.1), false),
                    ),
                    1 => (
                        "SELECT l.k, r.k FROM l LEFT JOIN r ON r.a = l.a",
                        model_join(&ml, &mr, |x, y| eq(y.1, x.1), true),
                    ),
                    2 => (
                        "SELECT l.k, r.k FROM l LEFT JOIN r ON r.c = l.b",
                        model_join(&ml, &mr, |x, y| eq(y.2, x.2), true),
                    ),
                    3 => (
                        "SELECT l.k, r.k FROM l LEFT JOIN r ON r.k = l.a",
                        model_join(&ml, &mr, |x, y| eq(Some(y.0), x.1), true),
                    ),
                    4 => (
                        "SELECT l.k, r.k FROM l LEFT JOIN r ON r.a = l.a AND r.c > l.b",
                        model_join(&ml, &mr, |x, y| eq(y.1, x.1) && gt(y.2, x.2), true),
                    ),
                    5 => (
                        "SELECT l.k, r.k FROM l LEFT JOIN r ON r.c > l.b",
                        model_join(&ml, &mr, |x, y| gt(y.2, x.2), true),
                    ),
                    _ => (
                        "SELECT x.k, y.k FROM l x LEFT JOIN l y ON y.a = x.b",
                        model_join(&ml, &ml, |x, y| eq(y.1, x.2), true),
                    ),
                };
                let mut got = q(&mut s, sql);
                got.sort();
                assert_eq!(got, want, "step {step}: {sql}");
            }
        }
    }
}
