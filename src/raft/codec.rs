//! Binary encoding of Raft messages, entries and snapshots, shared by the
//! on-disk log (`FileStorage`) and the TCP transport. Varints via
//! `crate::coding`; every byte string is `varint len | bytes`.

use super::{ConfState, Entry, EntryKind, HardState, Message, MsgType, Snapshot, SnapshotMeta};
use crate::coding::{get_varint, put_varint};

pub fn put_bytes(buf: &mut Vec<u8>, b: &[u8]) {
    put_varint(buf, b.len() as u64);
    buf.extend_from_slice(b);
}

pub fn get_bytes<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let n = get_varint(buf, pos)? as usize;
    let end = pos.checked_add(n)?;
    if end > buf.len() {
        return None;
    }
    let out = &buf[*pos..end];
    *pos = end;
    Some(out)
}

fn get_u8(buf: &[u8], pos: &mut usize) -> Option<u8> {
    let b = *buf.get(*pos)?;
    *pos += 1;
    Some(b)
}

pub fn put_entry(buf: &mut Vec<u8>, e: &Entry) {
    put_varint(buf, e.term);
    put_varint(buf, e.index);
    buf.push(e.kind as u8);
    put_bytes(buf, &e.data);
}

pub fn get_entry(buf: &[u8], pos: &mut usize) -> Option<Entry> {
    let term = get_varint(buf, pos)?;
    let index = get_varint(buf, pos)?;
    let kind = match get_u8(buf, pos)? {
        0 => EntryKind::Normal,
        1 => EntryKind::Noop,
        2 => EntryKind::ConfChange,
        _ => return None,
    };
    let data = get_bytes(buf, pos)?.to_vec();
    Some(Entry {
        term,
        index,
        kind,
        data,
    })
}

pub fn put_hard_state(buf: &mut Vec<u8>, hs: &HardState) {
    put_varint(buf, hs.term);
    put_varint(buf, hs.vote.map(|v| v + 1).unwrap_or(0));
    put_varint(buf, hs.commit);
}

pub fn get_hard_state(buf: &[u8], pos: &mut usize) -> Option<HardState> {
    let term = get_varint(buf, pos)?;
    let vote = match get_varint(buf, pos)? {
        0 => None,
        v => Some(v - 1),
    };
    let commit = get_varint(buf, pos)?;
    Some(HardState { term, vote, commit })
}

pub fn put_conf_state(buf: &mut Vec<u8>, cs: &ConfState) {
    put_varint(buf, cs.voters.len() as u64);
    for v in &cs.voters {
        put_varint(buf, *v);
    }
    put_varint(buf, cs.learners.len() as u64);
    for l in &cs.learners {
        put_varint(buf, *l);
    }
}

pub fn get_conf_state(buf: &[u8], pos: &mut usize) -> Option<ConfState> {
    let mut cs = ConfState::default();
    let n = get_varint(buf, pos)?;
    for _ in 0..n {
        cs.voters.push(get_varint(buf, pos)?);
    }
    let n = get_varint(buf, pos)?;
    for _ in 0..n {
        cs.learners.push(get_varint(buf, pos)?);
    }
    Some(cs)
}

pub fn put_snapshot(buf: &mut Vec<u8>, s: &Snapshot) {
    put_varint(buf, s.meta.index);
    put_varint(buf, s.meta.term);
    put_conf_state(buf, &s.meta.conf);
    put_bytes(buf, &s.data);
}

pub fn get_snapshot(buf: &[u8], pos: &mut usize) -> Option<Snapshot> {
    let index = get_varint(buf, pos)?;
    let term = get_varint(buf, pos)?;
    let conf = get_conf_state(buf, pos)?;
    let data = get_bytes(buf, pos)?.to_vec();
    Some(Snapshot {
        meta: SnapshotMeta { index, term, conf },
        data,
    })
}

fn msg_type_to_u8(t: MsgType) -> u8 {
    match t {
        MsgType::Hup => 0,
        MsgType::Beat => 1,
        MsgType::Propose => 2,
        MsgType::TransferLeader => 3,
        MsgType::AppendEntries => 4,
        MsgType::AppendResponse => 5,
        MsgType::RequestVote => 6,
        MsgType::RequestVoteResponse => 7,
        MsgType::RequestPreVote => 8,
        MsgType::RequestPreVoteResponse => 9,
        MsgType::Heartbeat => 10,
        MsgType::HeartbeatResponse => 11,
        MsgType::InstallSnapshot => 12,
        MsgType::ReadIndex => 13,
        MsgType::ReadIndexResponse => 14,
        MsgType::TimeoutNow => 15,
        MsgType::WrongIncarnation => 16,
    }
}

fn msg_type_from_u8(b: u8) -> Option<MsgType> {
    Some(match b {
        0 => MsgType::Hup,
        1 => MsgType::Beat,
        2 => MsgType::Propose,
        3 => MsgType::TransferLeader,
        4 => MsgType::AppendEntries,
        5 => MsgType::AppendResponse,
        6 => MsgType::RequestVote,
        7 => MsgType::RequestVoteResponse,
        8 => MsgType::RequestPreVote,
        9 => MsgType::RequestPreVoteResponse,
        10 => MsgType::Heartbeat,
        11 => MsgType::HeartbeatResponse,
        12 => MsgType::InstallSnapshot,
        13 => MsgType::ReadIndex,
        14 => MsgType::ReadIndexResponse,
        15 => MsgType::TimeoutNow,
        16 => MsgType::WrongIncarnation,
        _ => return None,
    })
}

pub fn encode_message(m: &Message) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    buf.push(msg_type_to_u8(m.typ));
    put_varint(&mut buf, m.from);
    put_varint(&mut buf, m.to);
    put_varint(&mut buf, m.term);
    put_varint(&mut buf, m.log_term);
    put_varint(&mut buf, m.index);
    put_varint(&mut buf, m.commit);
    buf.push(m.reject as u8);
    put_varint(&mut buf, m.reject_hint);
    put_bytes(&mut buf, &m.context);
    put_varint(&mut buf, m.entries.len() as u64);
    for e in &m.entries {
        put_entry(&mut buf, e);
    }
    match &m.snapshot {
        None => buf.push(0),
        Some(s) => {
            buf.push(1);
            put_snapshot(&mut buf, s);
        }
    }
    put_varint(&mut buf, m.from_inc);
    put_varint(&mut buf, m.to_inc);
    buf
}

pub fn decode_message(buf: &[u8]) -> Option<Message> {
    let mut pos = 0;
    let typ = msg_type_from_u8(get_u8(buf, &mut pos)?)?;
    let from = get_varint(buf, &mut pos)?;
    let to = get_varint(buf, &mut pos)?;
    let term = get_varint(buf, &mut pos)?;
    let mut m = Message::new(typ, from, to, term);
    m.log_term = get_varint(buf, &mut pos)?;
    m.index = get_varint(buf, &mut pos)?;
    m.commit = get_varint(buf, &mut pos)?;
    m.reject = get_u8(buf, &mut pos)? != 0;
    m.reject_hint = get_varint(buf, &mut pos)?;
    m.context = get_bytes(buf, &mut pos)?.to_vec();
    let n = get_varint(buf, &mut pos)?;
    for _ in 0..n {
        m.entries.push(get_entry(buf, &mut pos)?);
    }
    m.snapshot = match get_u8(buf, &mut pos)? {
        0 => None,
        1 => Some(get_snapshot(buf, &mut pos)?),
        _ => return None,
    };
    // Incarnations came later: a message from an older binary ends here.
    if pos < buf.len() {
        m.from_inc = get_varint(buf, &mut pos)?;
        m.to_inc = get_varint(buf, &mut pos)?;
    }
    if pos != buf.len() {
        return None;
    }
    Some(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_round_trip() {
        let mut m = Message::new(MsgType::AppendEntries, 1, 2, 7);
        m.log_term = 6;
        m.index = 41;
        m.commit = 40;
        m.reject = true;
        m.reject_hint = 39;
        m.context = b"ctx".to_vec();
        m.entries.push(Entry {
            term: 7,
            index: 42,
            kind: EntryKind::ConfChange,
            data: vec![1, 2, 3],
        });
        m.snapshot = Some(Snapshot {
            meta: SnapshotMeta {
                index: 30,
                term: 5,
                conf: ConfState {
                    voters: vec![1, 2, 3],
                    learners: vec![4],
                },
            },
            data: vec![9; 100],
        });
        m.from_inc = 1_796_000_000_123_456_789;
        m.to_inc = 5;
        let bytes = encode_message(&m);
        assert_eq!(decode_message(&bytes), Some(m.clone()));
        assert_eq!(decode_message(&bytes[..bytes.len() - 1]), None);
        // An older binary's message stops before the incarnations (here
        // the last 10 bytes: a 9-byte varint and a 1-byte one).
        let legacy = &bytes[..bytes.len() - 10];
        m.from_inc = 0;
        m.to_inc = 0;
        assert_eq!(decode_message(legacy), Some(m));
    }

    #[test]
    fn hard_state_vote_none_vs_zero() {
        for vote in [None, Some(0), Some(3)] {
            let hs = HardState {
                term: 2,
                vote,
                commit: 9,
            };
            let mut b = Vec::new();
            put_hard_state(&mut b, &hs);
            assert_eq!(get_hard_state(&b, &mut 0), Some(hs));
        }
    }
}
