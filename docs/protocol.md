# rkv client protocol

The wire protocol a client in any language needs in order to read and write an rkv cluster.
The Rust client (`src/replicated/client.rs`) is the reference. Every frame below has a golden copy in
[`protocol-vectors.json`](protocol-vectors.json), written by an encoder independent of the Rust code
(`scripts/protocol_vectors.py`). `replicated::command::tests::golden_protocol_vectors` checks that
the Rust encoder and decoder agree with each one. A client that encodes the same bytes, and
decodes them back to the same fields, speaks the protocol.

Admin requests (split, membership, merge steps) and transactions also travel on this protocol, but
they are not covered here. Use the `rkv` CLI for admin.

## Encoding

- **varint:** unsigned LEB128 (7 bits per byte, low bits first, high bit set on every byte but the
  last). Lengths, ids and counts are varints.
- **bytes:** a varint length, then the bytes. Strings are UTF-8 bytes.

## Frames

Every message on a connection, in either direction, is one frame:

```text
frame = len u32 little-endian (counts the tag and payload) | tag u8 | payload
```

| tag | frame    | direction       | payload                                 |
| --- | -------- | --------------- | --------------------------------------- |
| 2   | Request  | client → server | `id varint, kind u8, fields, [session]` |
| 3   | Response | server → client | `id varint, body u8, fields`            |
| 4   | Hello    | both ways       | `cluster varint`                        |

Tag 1 is Raft traffic between servers. A client never sends it. A frame longer than 256 MiB is
refused.

### Hello (optional)

A client may open a connection with a Hello that carries the cluster id it expects. The server
answers with its own id, and closes the connection if the two differ. This keeps a client pointed
at a reused port, or a stale address, from writing into the wrong cluster. For no check, skip the
Hello: a client that sends none is served. Id 0 is what a server without an id answers; it is not
a wildcard. A Hello carrying 0 to a server that has an id is closed like any other mismatch, and so
is a Hello carrying an id to a server that has none.

## Requests

`id` is chosen by the client; the response to a request carries the same id. The reference client
keeps one request in flight per connection: it sends a request, then reads frames until the
response with that id arrives. Do the same.

Give every attempt its own timeouts. A server can hold a request for seconds before it answers (a
leader cut off from its followers answers `Timeout` only when its own request timeout runs out),
and a machine that has gone away never answers. The reference client allows 300 ms to connect and
2 s for a reply, and treats either running out as a connection error.

| kind | request | fields                                                                                                                              |
| ---- | ------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| 1    | Put     | `key bytes, value bytes`                                                                                                            |
| 2    | Delete  | `key bytes`                                                                                                                         |
| 3    | Get     | `key bytes`                                                                                                                         |
| 4    | Scan    | `start bytes, end bytes, limit varint`: keys in `[start, end)`; an empty `end` means no upper bound; at most `limit` rows (0: none) |

**Session trailer (writes).** A Put or Delete may end with `session_id varint, seq varint`, which
makes it exactly-once:

- The client picks a random 64-bit `session_id` once and numbers its writes 1, 2, 3, …. Start at
  1: a write with `seq` 0 is answered `Ok` and never applied.
- A retry of the same write reuses the same `seq`.
- Replicas skip a write whose `seq` is not above the last one they applied for that session.
- A session may have at most one write in flight.
- A shard remembers 10,000 sessions. A new one past that evicts the session whose last write is
  oldest, and a retry from an evicted session is applied again. Keep one session per client
  process, not one per request.

Without the trailer, a retried write after a timeout may be applied twice. Reads take no trailer.

**Keys.** The empty key is refused. Keys starting with the bytes `00 00` are reserved for the
server, and any key containing the pair `00 00` is refused (transaction rows use it as a
separator). A binary key encoding must
avoid that pair; for example, write integers as fixed-width hex.

## Responses

| body | response   | fields                                                                   | client action                                                                                                                                                                                                                                                                                                                            |
| ---- | ---------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 0    | Ok         |                                                                          | write done                                                                                                                                                                                                                                                                                                                               |
| 1    | Value      | (none): the key is absent                                                |                                                                                                                                                                                                                                                                                                                                          |
| 2    | Value      | `value bytes`                                                            |                                                                                                                                                                                                                                                                                                                                          |
| 3    | Kvs        | `count varint, (key bytes, value bytes) × count`, in key order           |                                                                                                                                                                                                                                                                                                                                          |
| 4    | NotLeader  | `hint bytes`: the leader's client address, empty if unknown              | reconnect to the hint; if it is empty, try the next replica after a backoff                                                                                                                                                                                                                                                              |
| 5    | Timeout    |                                                                          | the request may still commit: retry (same session `seq` for a write) after a backoff                                                                                                                                                                                                                                                     |
| 6    | Error      | `message bytes`                                                          | refused; don't retry                                                                                                                                                                                                                                                                                                                     |
| 7    | WrongShard | `shard varint, start bytes, end bytes, count varint, addr bytes × count` | shard `shard` covers `[start, end)` at those addresses: record that in the shard map, then route the key by the map again. The range named is the key's owner when a split of the answering shard produced it; otherwise it is the answering shard's own range, which does not hold the key, so do not resend to `shard` without looking |
| 9    | Frozen     | `into varint`                                                            | the shard is being merged into `into`: refresh the map from the left neighbour and retry                                                                                                                                                                                                                                                 |

Bodies 8 (Status) and 10 (Txn) answer admin and transaction requests.

## Edges

What the server and the reference client do at the edges, so two clients do not each guess:

- **Frame length.** `len` counts the tag and the payload, and it is `len` that must be from 1 to
  256 MiB (268,435,456). On a `len` of 0, or over that, the server closes the connection
  without a reply. A client should refuse to send such a frame instead of retrying it: no replica will
  take it.
- **A request the server cannot decode** (unknown kind, truncated fields, a count with too few
  items behind it) closes the connection without a reply.
- **Varints.** A decoder reads at most 10 bytes. Encoders write the shortest form; the server
  also accepts longer encodings of the same number (`80 00` for 0), and a client should too.
- **Trailing bytes.** After a request's fields, any bytes left are read as the session
  trailer, on a read too. Bytes after the trailer make the request undecodable.
- **Hints.** A `NotLeader` hint is the address a node believes leads, and it can be stale. The
  reference client follows a hint after a 5 ms pause, including to an address that was not in
  its replica list (it adds it), and stops at its deadline: two nodes that each name the other
  cannot hold it longer than that. A client should pause between hints, or back off once it
  has followed more hints in a row than it knows replicas.
- **Text.** A hint and an `Error` message are UTF-8. The reference client refuses a response
  in which either is not.

## A minimal client

For one shard, which is what a fresh cluster serves:

1. Know the replicas' client addresses: each node's `--peer` address.
2. Connect to any one of them and send the request.
3. On `NotLeader` with a hint, move to the hint. On `NotLeader` with no hint or a connection error
   (an attempt's timeout included), try the next replica. On `Timeout`, ask the same replica again.
   Before each of those retries back off, from 10 ms and doubling up to 200 ms. Stop at your
   deadline.
4. Give every Put and Delete a session trailer, and keep its `seq` across retries.

A sharded cluster adds `WrongShard` and `Frozen` handling on top: keep a map of shards and their
`[start, end)` ranges, and route each key to its shard. `ShardedClient` in `client.rs` does this.

`scripts/rkv-cluster.sh` starts a local three-node cluster for tests.

## Conformance kit

A client passes the kit when it passes both halves:

1. **Golden frames.** Its own unit tests encode every frame in `protocol-vectors.json` to the same
   bytes and decode each one back to the same fields.
2. **Live cases.** `scripts/rkv_conformance.py --driver "<command>"` starts a local cluster and
   drives the client through a small driver program that the client project provides. The driver
   contract (JSON lines on stdin and stdout, byte strings in hex) is in the header of
   `src/bin/rkv-client-driver.rs`, which is the reference driver over the Rust client. The cases:

| case        | what the client must do                                                                                                                                                                         |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| basic       | put, get, overwrite, delete; a missing key reads as null and an empty value as empty; binary keys and values; a 1 MiB value                                                                     |
| scan        | bounded and unbounded ranges, limit (0 returns no rows), empty range, keys in order with their values                                                                                           |
| redirect    | given followers first, follow `NotLeader` to the leader                                                                                                                                         |
| crash       | the leader is killed mid-run: every later write still succeeds, and nothing written before is lost                                                                                              |
| rejected    | a key containing `00 00` returns "rejected" within 2 s (an `Error` is not retried)                                                                                                              |
| unavailable | with nothing listening, return "unavailable" near the client's timeout                                                                                                                          |
| retry       | a proxy drops the reply to a committed put; while the client retries, another client overwrites the key. The newer value must survive, which it does only if the retry keeps its session number |

CI runs the kit against the reference driver, and runs its negative control: the reference driver
with `RKV_DRIVER_BREAK=no-session` (puts without the session trailer) must fail `retry`. A
project's own negative control should check the reason by its code, not its wording: with
`--json out.json`, a failed case has `"code": "retry-applied-twice"` when the kit caught the
missing session, and `"inconclusive"` when leadership moved mid-case and the run says nothing.

## A cluster in another project's CI

```yaml
- uses: Savi-Swar/storage-engine/.github/actions/rkv-cluster@main
  with:
    nodes: 3
- run: SEARCH_STORE="rkv://$RKV_ADDRS" uv run pytest -q # for example
- run: '"$RKV_CLUSTER" kill 2' # faults, between steps
```

The action builds `rkv` from this repository, starts the cluster, and exports `RKV_ADDRS`, `RKV`,
`RKV_DRIVER`, `RKV_CLUSTER` and `RKV_CLUSTER_DIR`. It checks this repository out into
`.rkv/storage-engine` inside the calling job's workspace, so a later step that walks the tree
(`ruff check .`, a test discovery from the root) will see it: exclude `.rkv`. This repository's CI job `rkv-sidecar` uses it
the same way.
