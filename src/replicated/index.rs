//! Secondary indexes on the sharded store, built on the client over the
//! cross-shard transactions of [`super::txn`]. A row and the index entries
//! it changes are written in one transaction, so they commit together
//! even when they live on different shards; a lookup reads the entries
//! and their rows at one snapshot. See `docs/secondary-indexes.md`.
//!
//! User keys (the transaction layer adds its row suffixes after them):
//! - `r/<table>/<enc(pk)>`: the row;
//! - `x/<table>/<index>/<enc(v)> 00 <enc(pk)>`: a non-unique entry;
//! - `x/<table>/<index>/<enc(v)>`: a unique entry.
//!
//! Both entry shapes store the primary key as their value. `enc` escapes
//! `00` as `01 01` and `01` as `01 02`, so an encoded string has no zero
//! byte, keeps byte order, and a key never holds the transaction layer's
//! `00 00` separator.

use super::client::{ClientError, ShardedClient, Transaction, TxnError};
use super::txn;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// `(key, value)` pairs: `(pk, row)` from lookups, `(user key, value)`
/// inside.
pub type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Maps a row to its value in one index; `None` leaves the row out of it.
pub type Extract = fn(&[u8]) -> Option<Vec<u8>>;

/// One index of an [`IndexedTable`].
#[derive(Clone, Debug)]
pub struct IndexDef {
    pub name: String,
    /// At most one row per value: the entry key is the value alone, so two
    /// writers of one value conflict in the transaction layer.
    pub unique: bool,
    pub extract: Extract,
}

impl IndexDef {
    pub fn new(name: &str, extract: Extract) -> IndexDef {
        IndexDef {
            name: name.to_string(),
            unique: false,
            extract,
        }
    }

    pub fn unique(name: &str, extract: Extract) -> IndexDef {
        IndexDef {
            unique: true,
            ..IndexDef::new(name, extract)
        }
    }
}

/// Why an index operation failed.
#[derive(Debug)]
pub enum IndexError {
    /// From the transaction layer; `TxnError::Conflict` means retry from
    /// `begin`.
    Txn(TxnError),
    /// A unique index already maps `value` to another row, `holder`.
    Unique {
        index: String,
        value: Vec<u8>,
        holder: Vec<u8>,
    },
    /// An entry and its row disagree at one snapshot. The write path never
    /// produces this; it is reported, not filtered, so tests catch it.
    Inconsistent(String),
    /// A bad name or primary key.
    Invalid(String),
}

impl From<TxnError> for IndexError {
    fn from(e: TxnError) -> IndexError {
        IndexError::Txn(e)
    }
}

impl From<ClientError> for IndexError {
    fn from(e: ClientError) -> IndexError {
        IndexError::Txn(TxnError::Client(e))
    }
}

impl std::fmt::Display for IndexError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IndexError::Txn(e) => write!(f, "{e}"),
            IndexError::Unique {
                index,
                value,
                holder,
            } => write!(
                f,
                "unique index {index}: value {:?} is held by row {:?}",
                String::from_utf8_lossy(value),
                String::from_utf8_lossy(holder)
            ),
            IndexError::Inconsistent(s) => write!(f, "index inconsistent: {s}"),
            IndexError::Invalid(s) => write!(f, "invalid: {s}"),
        }
    }
}

impl std::error::Error for IndexError {}

impl IndexError {
    /// Worth running the transaction again from `begin`.
    pub fn is_conflict(&self) -> bool {
        matches!(self, IndexError::Txn(TxnError::Conflict(_)))
    }
}

/// Order-preserving escape with no zero byte in the output.
pub fn enc(b: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(b.len() + 2);
    for &c in b {
        match c {
            0 => out.extend_from_slice(&[1, 1]),
            1 => out.extend_from_slice(&[1, 2]),
            c => out.push(c),
        }
    }
    out
}

/// Inverse of [`enc`]; `None` for bytes `enc` cannot produce.
pub fn dec(b: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(b.len());
    let mut it = b.iter();
    while let Some(&c) = it.next() {
        match c {
            0 => return None,
            1 => match it.next() {
                Some(1) => out.push(0),
                Some(2) => out.push(1),
                _ => return None,
            },
            c => out.push(c),
        }
    }
    Some(out)
}

/// The first key after every key starting with `p` (`p` ends below 0xff).
fn prefix_end(p: &[u8]) -> Vec<u8> {
    let mut e = p.to_vec();
    let last = e.last_mut().expect("non-empty prefix");
    debug_assert!(*last < 0xff);
    *last += 1;
    e
}

/// The user key a raw engine row of a transaction belongs to, read from
/// the end (see [`txn::is_row`]); `None` for anything else.
fn row_user_key(row: &[u8]) -> Option<&[u8]> {
    if !txn::is_row(row) {
        return None;
    }
    let n = row.len();
    let lock = n > 3 && row[n - 3..n - 1] == *txn::SEP && row[n - 1] == b'l';
    if lock && txn::valid_key(&row[..n - 3]) {
        Some(&row[..n - 3])
    } else {
        Some(&row[..n - 11])
    }
}

fn valid_name(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic() && b != b'/')
}

/// How many raw rows one candidate scan asks for at a time.
pub const SCAN_PAGE: u64 = 1024;
/// How many times [`IndexedTable::run`] starts a transaction again after a
/// conflict before it gives up.
pub const RUN_ATTEMPTS: usize = 200;

/// A table with secondary indexes over a [`ShardedClient`]. Every writer
/// of the table must use the same index definitions.
#[derive(Clone, Debug)]
pub struct IndexedTable {
    name: String,
    indexes: Vec<IndexDef>,
}

impl IndexedTable {
    pub fn new(name: &str, indexes: Vec<IndexDef>) -> Result<IndexedTable, IndexError> {
        if !valid_name(name) {
            return Err(IndexError::Invalid(format!("table name {name:?}")));
        }
        let mut seen = BTreeSet::new();
        for i in &indexes {
            if !valid_name(&i.name) || !seen.insert(i.name.clone()) {
                return Err(IndexError::Invalid(format!("index name {:?}", i.name)));
            }
        }
        Ok(IndexedTable {
            name: name.to_string(),
            indexes,
        })
    }

    pub fn indexes(&self) -> &[IndexDef] {
        &self.indexes
    }

    fn rows_prefix(&self) -> Vec<u8> {
        format!("r/{}/", self.name).into_bytes()
    }

    fn index_prefix(&self, ix: &IndexDef) -> Vec<u8> {
        format!("x/{}/{}/", self.name, ix.name).into_bytes()
    }

    /// The user key of row `pk`.
    pub fn row_key(&self, pk: &[u8]) -> Vec<u8> {
        [self.rows_prefix(), enc(pk)].concat()
    }

    /// The user key of `pk`'s entry for `value` in index `ix`.
    pub fn entry_key(&self, ix: &IndexDef, value: &[u8], pk: &[u8]) -> Vec<u8> {
        let mut k = [self.index_prefix(ix), enc(value)].concat();
        if !ix.unique {
            k.push(0);
            k.extend(enc(pk));
        }
        k
    }

    /// The index value an entry key holds.
    fn entry_value(&self, ix: &IndexDef, key: &[u8]) -> Option<Vec<u8>> {
        let rest = key.strip_prefix(self.index_prefix(ix).as_slice())?;
        if ix.unique {
            dec(rest)
        } else {
            let at = rest.iter().position(|&b| b == 0)?;
            dec(&rest[..at])
        }
    }

    fn index(&self, name: &str) -> Result<&IndexDef, IndexError> {
        self.indexes
            .iter()
            .find(|i| i.name == name)
            .ok_or_else(|| IndexError::Invalid(format!("no index {name:?}")))
    }

    fn check_pk(pk: &[u8]) -> Result<(), IndexError> {
        if pk.is_empty() {
            return Err(IndexError::Invalid("empty primary key".into()));
        }
        Ok(())
    }

    /// Row `pk` at `t`'s snapshot (and `t`'s own writes).
    pub fn get(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        pk: &[u8],
    ) -> Result<Option<Vec<u8>>, IndexError> {
        Self::check_pk(pk)?;
        Ok(c.txn_get(t, &self.row_key(pk))?)
    }

    /// Insert or replace row `pk` in `t`, with its index entries.
    pub fn put(
        &self,
        c: &mut ShardedClient,
        t: &mut Transaction,
        pk: &[u8],
        row: &[u8],
    ) -> Result<(), IndexError> {
        self.change(c, t, pk, Some(row))
    }

    /// Delete row `pk` in `t`, with its index entries. Deleting a missing
    /// row writes its tombstone and nothing else.
    pub fn delete(
        &self,
        c: &mut ShardedClient,
        t: &mut Transaction,
        pk: &[u8],
    ) -> Result<(), IndexError> {
        self.change(c, t, pk, None)
    }

    /// The mutations `put`/`delete` add to a transaction, as a list (for
    /// harnesses that drive the commit protocol by hand). Reads the old
    /// row and any unique entries at `t`'s snapshot; writes nothing to `t`.
    pub fn mutations(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        pk: &[u8],
        new: Option<&[u8]>,
    ) -> Result<Vec<txn::Mutation>, IndexError> {
        Self::check_pk(pk)?;
        let row_key = self.row_key(pk);
        let old = c.txn_get(t, &row_key)?;
        let mut muts = Vec::new();
        for ix in &self.indexes {
            let o = old.as_deref().and_then(ix.extract);
            let n = new.and_then(ix.extract);
            if o == n {
                continue;
            }
            if let Some(n) = &n {
                let key = self.entry_key(ix, n, pk);
                if ix.unique {
                    if let Some(holder) = c.txn_get(t, &key)? {
                        if holder != pk {
                            return Err(IndexError::Unique {
                                index: ix.name.clone(),
                                value: n.clone(),
                                holder,
                            });
                        }
                    }
                }
                muts.push((key, Some(pk.to_vec())));
            }
            if let Some(o) = &o {
                muts.push((self.entry_key(ix, o, pk), None));
            }
        }
        muts.push((row_key, new.map(<[u8]>::to_vec)));
        Ok(muts)
    }

    fn change(
        &self,
        c: &mut ShardedClient,
        t: &mut Transaction,
        pk: &[u8],
        new: Option<&[u8]>,
    ) -> Result<(), IndexError> {
        for (k, v) in self.mutations(c, t, pk, new)? {
            match v {
                Some(v) => t.put(&k, &v),
                None => t.delete(&k),
            }
        }
        Ok(())
    }

    /// The live `(user key, value)` pairs in `[start, end)` at `t`'s
    /// snapshot. Candidates come from a plain scan of the raw rows there
    /// (every key with a data row visible at the snapshot has one by the
    /// time the scan runs) plus `t`'s own writes; the transactional read
    /// decides which are live, resolving locks.
    fn live(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        start: &[u8],
        end: &[u8],
    ) -> Result<Pairs, IndexError> {
        let mut keys: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut cursor = start.to_vec();
        loop {
            let page = c.scan(&cursor, Some(end), SCAN_PAGE)?;
            for (row, _) in &page {
                if let Some(k) = row_user_key(row) {
                    keys.insert(k.to_vec());
                }
            }
            match page.last() {
                Some((last, _)) if page.len() as u64 >= SCAN_PAGE => {
                    cursor = last.clone();
                    cursor.push(0);
                }
                _ => break,
            }
        }
        for (k, _) in t.written_range(start, end) {
            keys.insert(k.to_vec());
        }
        let keys: Vec<Vec<u8>> = keys.into_iter().collect();
        let values = c.txn_get_many(t, &keys)?;
        Ok(keys
            .into_iter()
            .zip(values)
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect())
    }

    /// Rows named by the live entries of `ix` in `[start, end)`, checked
    /// against the entries: `(pk, row)` in entry-key order.
    fn resolve_entries(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        ix: &IndexDef,
        start: &[u8],
        end: &[u8],
        want: impl Fn(&[u8]) -> bool,
    ) -> Result<Pairs, IndexError> {
        let entries = self.live(c, t, start, end)?;
        let row_keys: Vec<Vec<u8>> = entries.iter().map(|(_, pk)| self.row_key(pk)).collect();
        let rows = c.txn_get_many(t, &row_keys)?;
        let mut out = Vec::with_capacity(entries.len());
        for ((key, pk), row) in entries.into_iter().zip(rows) {
            let value = self.entry_value(ix, &key).ok_or_else(|| {
                IndexError::Inconsistent(format!("undecodable entry key {key:?}"))
            })?;
            let Some(row) = row else {
                return Err(IndexError::Inconsistent(format!(
                    "index {}: entry {:?} names missing row {:?} at ts {}",
                    ix.name,
                    String::from_utf8_lossy(&value),
                    String::from_utf8_lossy(&pk),
                    t.start_ts
                )));
            };
            let has = (ix.extract)(&row);
            if has.as_deref() != Some(value.as_slice()) || !want(&value) {
                return Err(IndexError::Inconsistent(format!(
                    "index {}: entry {:?} for row {:?}, whose value is {:?}, at ts {}",
                    ix.name,
                    String::from_utf8_lossy(&value),
                    String::from_utf8_lossy(&pk),
                    has.as_deref().map(String::from_utf8_lossy),
                    t.start_ts
                )));
            }
            out.push((pk, row));
        }
        Ok(out)
    }

    /// Rows whose value in `index` is `value`, at `t`'s snapshot (and with
    /// `t`'s own writes): `(pk, row)`, ordered by pk.
    pub fn lookup(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        index: &str,
        value: &[u8],
    ) -> Result<Pairs, IndexError> {
        let ix = self.index(index)?.clone();
        let mut key = [self.index_prefix(&ix), enc(value)].concat();
        if ix.unique {
            // One entry at most: a point read, then its row.
            let Some(pk) = c.txn_get(t, &key)? else {
                return Ok(Vec::new());
            };
            return self.unique_row(c, t, &ix, &key, pk, value);
        }
        key.push(0);
        let end = prefix_end(&key);
        self.resolve_entries(c, t, &ix, &key, &end, |v| v == value)
    }

    /// The unique entry `key` read as `pk`: its row, checked.
    fn unique_row(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        ix: &IndexDef,
        key: &[u8],
        pk: Vec<u8>,
        value: &[u8],
    ) -> Result<Pairs, IndexError> {
        let row = c.txn_get(t, &self.row_key(&pk))?;
        let has = row.as_deref().and_then(ix.extract);
        match row {
            Some(row) if has.as_deref() == Some(value) => Ok(vec![(pk, row)]),
            _ => Err(IndexError::Inconsistent(format!(
                "unique index {}: entry {key:?} names row {:?} whose value is {:?}, at ts {}",
                ix.name,
                String::from_utf8_lossy(&pk),
                has.as_deref().map(String::from_utf8_lossy),
                t.start_ts
            ))),
        }
    }

    /// Rows whose value in `index` is in `[lo, hi)` (`hi: None`: no upper
    /// bound), at `t`'s snapshot: `(pk, row)` ordered by value, then pk.
    pub fn range(
        &self,
        c: &mut ShardedClient,
        t: &Transaction,
        index: &str,
        lo: &[u8],
        hi: Option<&[u8]>,
    ) -> Result<Pairs, IndexError> {
        let ix = self.index(index)?.clone();
        let prefix = self.index_prefix(&ix);
        let start = [prefix.as_slice(), &enc(lo)].concat();
        let end = match hi {
            Some(hi) => [prefix.as_slice(), &enc(hi)].concat(),
            None => prefix_end(&prefix),
        };
        self.resolve_entries(c, t, &ix, &start, &end, |v| {
            v >= lo && hi.is_none_or(|hi| v < hi)
        })
    }

    /// Every row at `t`'s snapshot: `(pk, row)` ordered by pk.
    pub fn rows(&self, c: &mut ShardedClient, t: &Transaction) -> Result<Pairs, IndexError> {
        let prefix = self.rows_prefix();
        let live = self.live(c, t, &prefix, &prefix_end(&prefix))?;
        live.into_iter()
            .map(|(k, row)| {
                let pk = dec(&k[prefix.len()..])
                    .ok_or_else(|| IndexError::Inconsistent(format!("row key {k:?}")))?;
                Ok((pk, row))
            })
            .collect()
    }

    /// Check at `t`'s snapshot that every index holds exactly one entry
    /// per row with a value, naming that row, and nothing else. Returns the
    /// number of entries checked.
    pub fn audit(&self, c: &mut ShardedClient, t: &Transaction) -> Result<usize, IndexError> {
        let rows: BTreeMap<Vec<u8>, Vec<u8>> = self.rows(c, t)?.into_iter().collect();
        let mut n = 0;
        for ix in &self.indexes {
            let prefix = self.index_prefix(ix);
            let mut want: BTreeSet<(Vec<u8>, Vec<u8>)> = rows
                .iter()
                .filter_map(|(pk, row)| (ix.extract)(row).map(|v| (v, pk.clone())))
                .collect();
            for (key, pk) in self.live(c, t, &prefix, &prefix_end(&prefix))? {
                let v = self.entry_value(ix, &key).ok_or_else(|| {
                    IndexError::Inconsistent(format!("undecodable entry key {key:?}"))
                })?;
                if !ix.unique && key != self.entry_key(ix, &v, &pk) {
                    return Err(IndexError::Inconsistent(format!(
                        "index {}: entry key {key:?} stores pk {pk:?}",
                        ix.name
                    )));
                }
                if !want.remove(&(v.clone(), pk.clone())) {
                    return Err(IndexError::Inconsistent(format!(
                        "index {}: stale entry {:?} -> {:?} at ts {}",
                        ix.name,
                        String::from_utf8_lossy(&v),
                        String::from_utf8_lossy(&pk),
                        t.start_ts
                    )));
                }
                n += 1;
            }
            if let Some((v, pk)) = want.into_iter().next() {
                return Err(IndexError::Inconsistent(format!(
                    "index {}: row {:?} has no entry for {:?} at ts {}",
                    ix.name,
                    String::from_utf8_lossy(&pk),
                    String::from_utf8_lossy(&v),
                    t.start_ts
                )));
            }
        }
        Ok(n)
    }

    /// Run `f` in a fresh transaction and commit it, starting again after
    /// a conflict (in `f`'s reads or at commit) up to [`RUN_ATTEMPTS`]
    /// times. Returns `f`'s result and the commit timestamp. Any other
    /// error is returned as is; a commit that fails with a client error may
    /// or may not have committed (settle it with
    /// [`ShardedClient::txn_outcome`]), so it is not retried.
    pub fn run<T>(
        c: &mut ShardedClient,
        mut f: impl FnMut(&mut ShardedClient, &mut Transaction) -> Result<T, IndexError>,
    ) -> Result<(T, u64), IndexError> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut t = c.begin()?;
            let r = match f(c, &mut t) {
                Ok(v) => c.commit(t).map(|ts| (v, ts)).map_err(IndexError::from),
                Err(e) => Err(e),
            };
            match r {
                Err(e) if e.is_conflict() && attempt < RUN_ATTEMPTS => {
                    // A little jitter so retrying writers of one row spread.
                    let ms = 1 + super::rt::random_u64() % (attempt.min(20) as u64);
                    super::rt::sleep(Duration::from_millis(ms));
                }
                r => return r,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn city(row: &[u8]) -> Option<Vec<u8>> {
        let s = std::str::from_utf8(row).ok()?;
        s.split(';')
            .find_map(|f| f.strip_prefix("city="))
            .map(|v| v.as_bytes().to_vec())
    }

    fn table() -> IndexedTable {
        IndexedTable::new(
            "people",
            vec![IndexDef::new("city", city), IndexDef::unique("email", city)],
        )
        .unwrap()
    }

    #[test]
    fn enc_round_trips_keeps_order_and_has_no_zero_byte() {
        let mut samples: Vec<Vec<u8>> = vec![vec![], vec![0], vec![1], vec![2], vec![0xff]];
        for a in 0..=3u8 {
            for b in [0u8, 1, 2, 0x7f, 0xff] {
                samples.push(vec![a, b]);
                samples.push(vec![b, a, 0]);
            }
        }
        samples.push((0..=255).collect());
        for s in &samples {
            let e = enc(s);
            assert!(!e.contains(&0), "{s:?} -> {e:?}");
            assert_eq!(dec(&e).as_deref(), Some(s.as_slice()));
        }
        for a in &samples {
            for b in &samples {
                assert_eq!(a.cmp(b), enc(a).cmp(&enc(b)), "{a:?} vs {b:?}");
                // The terminated form orders the same way: what puts all
                // entries of one value together and in value order.
                let ta = [enc(a), vec![0]].concat();
                let tb = [enc(b), vec![0]].concat();
                assert_eq!(a.cmp(b), ta.cmp(&tb), "{a:?} vs {b:?}");
            }
        }
        assert_eq!(dec(&[0]), None);
        assert_eq!(dec(&[1]), None);
        assert_eq!(dec(&[1, 3]), None);
    }

    #[test]
    fn keys_are_valid_transactional_keys() {
        let t = table();
        let nasty: [&[u8]; 5] = [b"a", b"\x00", b"\x00\x00", b"\x01\x00\x01", b"x\x00"];
        for pk in nasty {
            assert!(txn::valid_key(&t.row_key(pk)), "{pk:?}");
            for v in nasty.iter().chain([&&b""[..]]) {
                for ix in t.indexes() {
                    let k = t.entry_key(ix, v, pk);
                    assert!(txn::valid_key(&k), "{k:?}");
                    assert_ne!(k.last(), Some(&0), "{k:?}");
                    assert_eq!(t.entry_value(ix, &k).as_deref(), Some(*v));
                    // The user key of each of its rows comes back.
                    for r in [
                        txn::lock_key(&k),
                        txn::data_key(&k, 7),
                        txn::write_key(&k, 9),
                    ] {
                        assert_eq!(row_user_key(&r), Some(k.as_slice()), "{r:?}");
                    }
                }
            }
        }
        // A timestamp whose last bytes look like a lock suffix.
        let k = t.row_key(b"p");
        let r = txn::data_key(&k, !0x6c_u64);
        assert!(r.ends_with(b"\x00\x00l"));
        assert_eq!(row_user_key(&r), Some(k.as_slice()));
        assert_eq!(row_user_key(b"plain"), None);
    }

    #[test]
    fn lookup_range_brackets_one_values_entries() {
        let t = table();
        let ix = &t.indexes()[0];
        let mut lo = [t.index_prefix(ix), enc(b"a")].concat();
        lo.push(0);
        let hi = prefix_end(&lo);
        for pk in [&b"\x00"[..], b"\x01", b"zz", b"\xff\xff"] {
            let k = t.entry_key(ix, b"a", pk);
            assert!(lo <= k && k < hi, "{k:?}");
            for other in [&b""[..], b"\x00", b"a\x00", b"ab", b"b", b"`"] {
                let k = t.entry_key(ix, other, pk);
                assert!(!(lo <= k && k < hi), "{other:?}: {k:?}");
            }
        }
    }

    #[test]
    fn bad_names_and_duplicate_indexes_are_refused() {
        assert!(IndexedTable::new("a/b", vec![]).is_err());
        assert!(IndexedTable::new("", vec![]).is_err());
        assert!(IndexedTable::new("t", vec![IndexDef::new("i/j", city)]).is_err());
        assert!(IndexedTable::new(
            "t",
            vec![IndexDef::new("i", city), IndexDef::unique("i", city)]
        )
        .is_err());
        assert!(IndexedTable::new("t", vec![IndexDef::new("i", city)]).is_ok());
    }
}
