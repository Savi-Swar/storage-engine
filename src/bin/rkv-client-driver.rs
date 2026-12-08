//! The reference driver for the rkv client conformance kit
//! (docs/protocol.md, "Conformance kit"): the Rust client behind the
//! driver contract every client must offer.
//!
//! rkv-client-driver --addrs 127.0.0.1:24100,127.0.0.1:24200 [--timeout-ms 10000] [--rpc-timeout-ms 2000]
//!
//! One JSON request per stdin line, one JSON reply per stdout line, in order.
//! Byte strings are lowercase hex.
//!
//! ```text
//! {"op":"put","key":"6b","value":"76"}           -> {"ok":true}
//! {"op":"delete","key":"6b"}                     -> {"ok":true}
//! {"op":"get","key":"6b"}                        -> {"ok":true,"value":"76"} | {"ok":true,"value":null}
//! {"op":"scan","start":"61","end":null,"limit":5} -> {"ok":true,"kvs":[["61","31"],...]}
//! failure                                        -> {"ok":false,"error":"rejected"|"unavailable","message":"..."}
//! ```
//!
//! "rejected": the server refused the request (an `Error` response), returned
//! at once. "unavailable": no node answered before the timeout.
//!
//! `RKV_DRIVER_BREAK=no-session` sends puts without the session trailer: the
//! kit's negative control, which its `retry` case must fail.

use lsm::replicated::command::{RequestKind, ResponseBody};
use lsm::replicated::{Client, ClientError};
use serde_json::{json, Value};
use std::io::{BufRead, Write};
use std::time::Duration;

fn unhex(v: &Value) -> Result<Vec<u8>, String> {
    let s = v.as_str().ok_or("expected a hex string")?;
    if s.len() % 2 != 0 {
        return Err("odd-length hex".into());
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn fail(e: ClientError) -> Value {
    let (kind, msg) = match e {
        ClientError::Rejected(m) => ("rejected", m),
        ClientError::Unavailable(m) => ("unavailable", m),
        ClientError::WrongCluster(m) => ("unavailable", m),
    };
    json!({"ok": false, "error": kind, "message": msg})
}

fn handle(c: &mut Client, req: &Value) -> Result<Value, String> {
    let op = req["op"].as_str().ok_or("missing op")?;
    Ok(match op {
        "put" if std::env::var("RKV_DRIVER_BREAK").as_deref() == Ok("no-session") => {
            let kind = RequestKind::Put {
                key: unhex(&req["key"])?,
                value: unhex(&req["value"])?,
            };
            match c.call_session(kind, None) {
                Ok(ResponseBody::Ok) => json!({"ok": true}),
                Ok(other) => {
                    json!({"ok": false, "error": "rejected", "message": format!("{other:?}")})
                }
                Err(e) => fail(e),
            }
        }
        "put" => match c.put(&unhex(&req["key"])?, &unhex(&req["value"])?) {
            Ok(()) => json!({"ok": true}),
            Err(e) => fail(e),
        },
        "delete" => match c.delete(&unhex(&req["key"])?) {
            Ok(()) => json!({"ok": true}),
            Err(e) => fail(e),
        },
        "get" => match c.get(&unhex(&req["key"])?) {
            Ok(v) => json!({"ok": true, "value": v.map(|v| hex(&v))}),
            Err(e) => fail(e),
        },
        "scan" => {
            let end = match &req["end"] {
                Value::Null => None,
                v => Some(unhex(v)?),
            };
            let limit = req["limit"].as_u64().ok_or("missing limit")?;
            match c.scan(&unhex(&req["start"])?, end.as_deref(), limit) {
                Ok(kvs) => json!({
                    "ok": true,
                    "kvs": kvs.iter().map(|(k, v)| json!([hex(k), hex(v)])).collect::<Vec<_>>()
                }),
                Err(e) => fail(e),
            }
        }
        other => return Err(format!("unknown op {other:?}")),
    })
}

fn main() {
    let mut addrs = None;
    let mut timeout = Duration::from_secs(10);
    let mut rpc = Duration::from_secs(2);
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut val = || args.next().expect("flag needs a value");
        match a.as_str() {
            "--addrs" => addrs = Some(val()),
            "--timeout-ms" => timeout = Duration::from_millis(val().parse().expect("ms")),
            "--rpc-timeout-ms" => rpc = Duration::from_millis(val().parse().expect("ms")),
            other => panic!("unknown flag {other}"),
        }
    }
    let addrs: Vec<String> = addrs
        .expect("--addrs host:port,...")
        .split(',')
        .map(str::to_string)
        .collect();
    let mut c = Client::new(addrs);
    c.timeout = timeout;
    c.rpc_timeout = rpc;
    let stdout = std::io::stdout();
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("stdin");
        if line.trim().is_empty() {
            continue;
        }
        let reply = serde_json::from_str::<Value>(&line)
            .map_err(|e| e.to_string())
            .and_then(|req| handle(&mut c, &req))
            .unwrap_or_else(|e| json!({"ok": false, "error": "bad_request", "message": e}));
        let mut out = stdout.lock();
        writeln!(out, "{reply}").expect("stdout");
        out.flush().expect("stdout");
    }
}
