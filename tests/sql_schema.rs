//! Online schema change: `ALTER TABLE ADD COLUMN` as a catalog-only
//! change, and `CREATE INDEX` built while other sessions write the table
//! (`src/sql/online.rs`).

use lsm::sql::online::{verify_index, OnlineOptions};
use lsm::sql::{QueryResult, Session, Value};
use lsm::{Db, Error, Options};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn open(dir: &std::path::Path) -> Db {
    Db::open(dir, Options::small_for_tests()).unwrap()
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

/// Run `sql` in autocommit mode, retrying write-write conflicts.
fn exec_retry(s: &mut Session<'_>, sql: &str) -> u64 {
    loop {
        match s.query(sql) {
            Ok(r) => return r.affected,
            Err(Error::Conflict) => std::thread::yield_now(),
            Err(e) => panic!("{sql}: {e}"),
        }
    }
}

fn verify(db: &Db, name: &str) -> u64 {
    let mut txn = db.begin();
    verify_index(&mut txn, name).unwrap_or_else(|e| panic!("{e}"))
}

#[test]
fn add_column_reads_defaults_without_rewriting_rows() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = open(dir.path());
        let mut s = Session::new(&db);
        s.execute(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
             INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');
             ALTER TABLE t ADD COLUMN qty INT NOT NULL DEFAULT 7;
             ALTER TABLE t ADD note TEXT;",
        )
        .unwrap();
        assert_eq!(
            q(&mut s, "SELECT id, name, qty, note FROM t ORDER BY id"),
            ["1|a|7|NULL", "2|b|7|NULL", "3|c|7|NULL"]
        );
        // New rows: omitted columns take their defaults.
        s.execute(
            "INSERT INTO t (id, name) VALUES (4, 'd'); INSERT INTO t VALUES (5, 'e', 1, 'x')",
        )
        .unwrap();
        // An old row rewritten by UPDATE now stores every column.
        s.execute("UPDATE t SET note = 'seen' WHERE id = 2")
            .unwrap();
        assert_eq!(
            q(
                &mut s,
                "SELECT id, qty, note FROM t WHERE qty = 7 ORDER BY id"
            ),
            ["1|7|NULL", "2|7|seen", "3|7|NULL", "4|7|NULL"]
        );
        // Errors leave the table alone.
        for bad in [
            "ALTER TABLE t ADD COLUMN must INT NOT NULL",
            "ALTER TABLE t ADD COLUMN qty INT",
            "ALTER TABLE t ADD COLUMN k INT PRIMARY KEY",
            "ALTER TABLE t ADD COLUMN w INT DEFAULT 'text'",
            "ALTER TABLE t ADD COLUMN w INT DEFAULT id",
            "ALTER TABLE nope ADD COLUMN w INT",
        ] {
            assert!(s.query(bad).is_err(), "{bad} should fail");
        }
        assert!(s.query("INSERT INTO t VALUES (6, 'f', NULL, 'x')").is_err());
        // An index over the added column covers the old rows too.
        s.execute("CREATE INDEX t_qty ON t (qty)").unwrap();
        assert_eq!(verify(&db, "t_qty"), 5);
    }
    // And all of it survives a reopen.
    let db = open(dir.path());
    let mut s = Session::new(&db);
    assert_eq!(
        q(&mut s, "SELECT id, name, qty, note FROM t ORDER BY id"),
        [
            "1|a|7|NULL",
            "2|b|7|seen",
            "3|c|7|NULL",
            "4|d|7|NULL",
            "5|e|1|x"
        ]
    );
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM t WHERE qty = 1"), ["1"]);
}

#[test]
fn add_column_with_a_default_in_create_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut s = Session::new(&db);
    s.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, v FLOAT DEFAULT -1.5, f BOOL DEFAULT NULL);
         INSERT INTO t (id) VALUES (1);",
    )
    .unwrap();
    assert_eq!(q(&mut s, "SELECT id, v, f FROM t"), ["1|-1.5|NULL"]);
}

#[test]
fn index_built_online_under_concurrent_writers_is_exact() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut s = Session::new(&db);
    s.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, pad TEXT)")
        .unwrap();
    let initial = 20_000u64;
    let pad = "p".repeat(64);
    for chunk in (0..initial).collect::<Vec<_>>().chunks(500) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|i| format!("({i}, {}, '{pad}')", i % 97))
            .collect();
        s.execute(&format!("INSERT INTO t VALUES {}", vals.join(",")))
            .unwrap();
    }

    let next_id = AtomicU64::new(initial);
    let stop = AtomicBool::new(false);
    let ops = AtomicU64::new(0);
    let (during, report) = std::thread::scope(|sc| {
        for w in 0..4u64 {
            let (db, next_id, stop, ops, pad) = (&db, &next_id, &stop, &ops, &pad);
            sc.spawn(move || {
                let mut s = Session::new(db);
                let mut rng = StdRng::seed_from_u64(w);
                while !stop.load(Ordering::Relaxed) {
                    let hi = next_id.load(Ordering::Relaxed);
                    let id = rng.gen_range(0..hi);
                    let v = rng.gen_range(0..97);
                    match rng.gen_range(0..10) {
                        0..=3 => {
                            let id = next_id.fetch_add(1, Ordering::Relaxed);
                            exec_retry(
                                &mut s,
                                &format!("INSERT INTO t VALUES ({id}, {v}, '{pad}')"),
                            );
                        }
                        4..=7 => {
                            exec_retry(&mut s, &format!("UPDATE t SET v = {v} WHERE id = {id}"));
                        }
                        _ => {
                            exec_retry(&mut s, &format!("DELETE FROM t WHERE id = {id}"));
                        }
                    }
                    ops.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        // Let the writers get going, then build.
        while ops.load(Ordering::Relaxed) < 200 {
            std::thread::yield_now();
        }
        let before = ops.load(Ordering::Relaxed);
        let mut s = Session::new(&db);
        s.online = OnlineOptions {
            batch: 250,
            ..OnlineOptions::default()
        };
        s.execute("CREATE INDEX t_v ON t (v)").unwrap();
        let during = ops.load(Ordering::Relaxed) - before;
        // Keep writing to the now-public index for a moment.
        std::thread::sleep(Duration::from_millis(200));
        stop.store(true, Ordering::Relaxed);
        (during, s.last_online.clone().unwrap())
    });
    eprintln!(
        "online build: {} rows in {} batches, {} conflicts retried, barrier {:?}; \
         {during} writer statements committed during the build",
        report.backfilled, report.batches, report.conflicts, report.barrier_wait
    );
    assert!(during > 0, "no writes overlapped the build");
    assert!(report.batches > 10);
    let entries = verify(&db, "t_v");
    let mut s = Session::new(&db);
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM t"), [entries.to_string()]);
    // The planner uses it now, and agrees with a full scan.
    for v in [0, 13, 96] {
        let via_index = q(
            &mut s,
            &format!("SELECT id FROM t WHERE v = {v} ORDER BY id"),
        );
        let via_scan = q(
            &mut s,
            &format!("SELECT id FROM t WHERE v + 0 = {v} ORDER BY id"),
        );
        assert_eq!(via_index, via_scan, "v = {v}");
    }
}

#[test]
fn online_build_waits_for_transactions_older_than_the_index() {
    // A transaction that began before the index existed does not maintain
    // it. Without the barrier its row would be committed after the backfill
    // read the table, with no entry.
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut s = Session::new(&db);
    s.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1, 10)")
        .unwrap();
    let mut old = Session::new(&db);
    old.execute("BEGIN; INSERT INTO t VALUES (2, 20)").unwrap();

    // Set when the build starts its barrier wait (only this test sets it).
    static IN_BARRIER: AtomicBool = AtomicBool::new(false);
    let done = AtomicBool::new(false);
    std::thread::scope(|sc| {
        let h = sc.spawn(|| {
            let mut s = Session::new(&db);
            s.online.on_barrier = Some(|| IN_BARRIER.store(true, Ordering::Release));
            s.execute("CREATE INDEX t_v ON t (v)").unwrap();
            done.store(true, Ordering::Release);
            s.last_online.unwrap()
        });
        // Hold the older transaction for 300 ms from the start of the
        // build's barrier wait, so that wait is at least 300 ms whenever
        // the build got there. (A fixed sleep from the spawn assumed it
        // got there within 50 ms.)
        let deadline = Instant::now() + Duration::from_secs(30);
        while !IN_BARRIER.load(Ordering::Acquire) {
            assert!(
                Instant::now() < deadline,
                "the build never reached its barrier"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            !done.load(Ordering::Acquire),
            "index published while an older transaction was open"
        );
        old.execute("COMMIT").unwrap();
        let report = h.join().unwrap();
        assert!(
            report.barrier_wait >= Duration::from_millis(300),
            "{report:?}"
        );
    });
    assert_eq!(verify(&db, "t_v"), 2);
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE v = 20"), ["2"]);

    // A barrier that times out drops the half-built index.
    let mut old = Session::new(&db);
    old.execute("BEGIN; INSERT INTO t VALUES (3, 30)").unwrap();
    s.online.barrier_timeout = Duration::from_millis(100);
    let e = s.query("CREATE INDEX t_v2 ON t (v)").unwrap_err();
    assert!(e.to_string().contains("still open"), "{e}");
    old.execute("COMMIT").unwrap();
    s.execute("CREATE INDEX t_v2 ON t (v)").unwrap();
    assert_eq!(verify(&db, "t_v2"), 3);
}

#[test]
fn online_unique_build_rejects_duplicates_and_cleans_up() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    let mut s = Session::new(&db);
    s.online.batch = 3;
    s.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, email TEXT);
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL), (4, NULL), (5, 'c'), (6, 'd'), (7, 'b');",
    )
    .unwrap();
    let e = s
        .query("CREATE UNIQUE INDEX t_email ON t (email)")
        .unwrap_err();
    assert!(e.to_string().contains("violated"), "{e}");
    // The failed index is gone: no entries are maintained, the name is free.
    s.execute("INSERT INTO t VALUES (8, 'e')").unwrap();
    s.execute("DELETE FROM t WHERE id = 7").unwrap();
    s.execute("CREATE UNIQUE INDEX t_email ON t (email)")
        .unwrap();
    assert_eq!(verify(&db, "t_email"), 7);
    assert!(s.query("INSERT INTO t VALUES (9, 'a')").is_err());
    s.execute("INSERT INTO t VALUES (9, NULL)").unwrap();
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE email = 'b'"), ["2"]);
    let _ = Value::Null;
}
