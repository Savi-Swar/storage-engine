//! The tick data set used by `tickload` and `tsbench`: one real (or
//! synthetic) trading day of order-book messages, replayed for `symbols`
//! symbols over as many days as the row count needs. Symbol `s` adds
//! `s * 1_000_000` to every price; day `d` adds `d * 86_400 s` to every
//! timestamp. The distribution is real, the volume is not.

use super::Tick;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::Path;

pub const DAY_NS: i64 = 86_400_000_000_000;

/// One day of messages, timestamps in nanoseconds since midnight.
pub struct Day {
    pub ticks: Vec<Tick>,
    pub source: String,
}

impl Day {
    /// A LOBSTER message file (`time,type,order_id,size,price,direction`).
    pub fn lobster(path: &Path) -> std::io::Result<Day> {
        let f = fs::File::open(path)?;
        let mut ticks = Vec::new();
        for line in BufReader::new(f).lines() {
            let line = line?;
            let mut it = line.split(',');
            let (Some(t), Some(ty), Some(oid), Some(sz), Some(px), Some(dir)) = (
                it.next(),
                it.next(),
                it.next(),
                it.next(),
                it.next(),
                it.next(),
            ) else {
                continue;
            };
            let secs: f64 = t.trim().parse().unwrap_or(0.0);
            ticks.push(Tick {
                ts: (secs * 1e9) as i64,
                typ: ty.trim().parse().unwrap_or(0),
                order_id: oid.trim().parse().unwrap_or(0),
                size: sz.trim().parse().unwrap_or(0),
                price: px.trim().parse().unwrap_or(0),
                direction: dir.trim().parse().unwrap_or(0),
            });
        }
        // LOBSTER times are non-decreasing; make sure.
        ticks.sort_by_key(|t| t.ts);
        let name = path
            .file_name()
            .map(|f| f.to_string_lossy().into_owned())
            .unwrap_or_default();
        Ok(Day {
            source: format!("{name} ({} messages)", ticks.len()),
            ticks,
        })
    }

    /// Same field shapes as the LOBSTER day: 270k events over 6.5 hours.
    pub fn synthetic() -> Day {
        let mut ticks = Vec::with_capacity(270_000);
        let mut t = 34_200_000_000_000i64;
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut px = 2_238_000i64;
        for i in 0..270_000u64 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            t += ((x % 200_000_000) as i64) + 1;
            px += (x >> 20) as i64 % 300 - 150;
            ticks.push(Tick {
                ts: t,
                typ: 1 + (x % 5) as u8,
                order_id: 10_000_000 + i * 7,
                size: 1 + (x % 300) as u32,
                price: px,
                direction: if x & 1 == 0 { 1 } else { -1 },
            });
        }
        Day {
            source: "synthetic (270000 messages per day)".into(),
            ticks,
        }
    }

    /// The first `rows` ticks of `symbol`, in time order.
    pub fn symbol_ticks(&self, symbol: u32, rows: u64) -> impl Iterator<Item = Tick> + '_ {
        let scale = symbol as i64 * 1_000_000;
        let n = self.ticks.len() as u64;
        (0..rows).map(move |i| {
            let d = (i / n) as i64;
            let t = self.ticks[(i % n) as usize];
            Tick {
                ts: d * DAY_NS + t.ts,
                price: t.price + scale,
                ..t
            }
        })
    }
}
