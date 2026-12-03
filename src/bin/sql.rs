//! `sql`: run SQL against an engine directory.
//!
//! ```text
//! sql --dir ./data -e "CREATE TABLE t (id INT PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a')"
//! sql --dir ./data -e "SELECT * FROM t"
//! sql --dir ./data < script.sql
//! sql --dir ./data              # interactive: one statement per ';'
//! ```

use clap::Parser;
use lsm::sql::{QueryResult, Session};
use lsm::{Db, Options};
use std::io::{BufRead, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
#[command(about = "SQL subset over the LSM engine")]
struct Cli {
    #[arg(long)]
    dir: PathBuf,
    /// Run these statements and exit.
    #[arg(short = 'e', long)]
    execute: Option<String>,
    /// Run transactions in serializable mode (default: snapshot isolation).
    #[arg(long)]
    serializable: bool,
    /// Print elapsed time per statement batch.
    #[arg(long)]
    timing: bool,
}

fn print(r: &QueryResult) {
    if r.columns.is_empty() {
        if r.affected > 0 {
            println!("OK, {} row(s)", r.affected);
        } else {
            println!("OK");
        }
        return;
    }
    let cells: Vec<Vec<String>> = r
        .rows
        .iter()
        .map(|row| row.iter().map(|v| v.to_string()).collect())
        .collect();
    let mut w: Vec<usize> = r.columns.iter().map(|c| c.chars().count()).collect();
    for row in &cells {
        for (i, c) in row.iter().enumerate() {
            w[i] = w[i].max(c.chars().count());
        }
    }
    let line = |vals: &[String]| {
        vals.iter()
            .enumerate()
            .map(|(i, v)| format!("{v:<width$}", width = w[i]))
            .collect::<Vec<_>>()
            .join(" | ")
    };
    println!("{}", line(&r.columns));
    println!(
        "{}",
        w.iter()
            .map(|n| "-".repeat(*n))
            .collect::<Vec<_>>()
            .join("-+-")
    );
    for row in &cells {
        println!("{}", line(row));
    }
    println!(
        "({} row{})",
        cells.len(),
        if cells.len() == 1 { "" } else { "s" }
    );
}

fn run(s: &mut Session<'_>, sql: &str, timing: bool) -> bool {
    let t = Instant::now();
    match s.execute(sql) {
        Ok(results) => {
            for r in &results {
                print(r);
            }
            if timing {
                eprintln!("time: {:.3} ms", t.elapsed().as_secs_f64() * 1e3);
            }
            true
        }
        Err(e) => {
            eprintln!("error: {e}");
            false
        }
    }
}

fn main() {
    let cli = Cli::parse();
    let db = Db::open(&cli.dir, Options::default()).unwrap_or_else(|e| {
        eprintln!("open {}: {e}", cli.dir.display());
        std::process::exit(1)
    });
    let mut s = Session::new(&db);
    s.serializable = cli.serializable;
    if let Some(sql) = cli.execute {
        std::process::exit(if run(&mut s, &sql, cli.timing) { 0 } else { 1 });
    }
    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        let mut all = String::new();
        stdin.lock().read_to_string(&mut all).expect("read stdin");
        std::process::exit(if run(&mut s, &all, cli.timing) { 0 } else { 1 });
    }
    let mut buf = String::new();
    loop {
        print!("{}", if buf.is_empty() { "sql> " } else { "...> " });
        std::io::stdout().flush().ok();
        let mut line = String::new();
        if stdin.lock().read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        buf.push_str(&line);
        if line.trim_end().ends_with(';') {
            run(&mut s, &buf, cli.timing);
            buf.clear();
        }
    }
}
