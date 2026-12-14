# silt — ExEx state-diff feed + chain-state cache

A four-crate workspace (reth enters nobody's tree but silt-node's and its
host binary's):

| Crate | What | Depends on |
|---|---|---|
| `silt-wire` | Diff/head/receipt wire types, framing, handshake | serde + postcard only |
| `silt-node` | Library any reth node installs: the feed ExEx + TCP publisher, the TCP lookup server (D9), `silt_multiproof` (D8) | reth (pinned), wire |
| `silt-exex` | Thin host binary: stock reth (`EthereumNode`, stock CLI) with silt-node installed | silt-node, reth (pinned) |
| `silt-cache` | Consumer: subscribes, maintains a coherent chain-state cache; misses go to the lookup fast path (D9), falling back to `eth_*` RPC | wire, HTTP JSON-RPC client; **no reth** |

The cache exposes its own Chain-*shaped* async API (whole-account read,
storage-slot read, head/block by number): what an executor asks of its
state source. silt depends on no executor but reth's own (D17); a consumer
maps the API onto its executor's state trait in its own code.

## 0. Fixed design decisions

- **D1 — Transport is a custom RPC over TCP** (not a Unix socket: consumer
  may live on another machine). Length-prefixed (`u32` LE) postcard frames,
  handshake with an exact-match `VERSION`, not bumped while every consumer
  is ours (see D12). Push stream + one request
  (`Subscribe { from }`). No TLS/auth in v0: bind to a private interface /
  WireGuard; documented as an ops constraint, revisit if that ever changes.
- **D2 — Standard JSON-RPC is always the fallback** (`eth_getStorageAt`,
  `eth_getBalance`, `eth_getCode`, `eth_getTransactionCount`,
  `eth_getBlockByNumber`), pinned to a block hash. The feed is a coherence
  and latency upgrade, never the only source. Cold start, gaps, and
  never-touched keys all resolve via RPC.
- **D3 — Reorg = drop-to-cold.** On any chain break (reorg frame, parent
  mismatch, gap, decode error): discard carried state, resubscribe at tip,
  refill lazily. A provenance bit (diff-applied vs lazily-fetched) is
  reserved on every cache entry **now** so a future layered/versioned
  design stays cheap; no other reorg machinery in v0.
  **Amended (2026-11-17, D12): a `Reorg` frame rolls the cache back to
  the fork** and the new chain's diffs apply on top. Drop-to-cold remains
  the answer to every other break, and to reorgs deeper than the undo
  journal.
- **D4 — Wire types are dependency-free primitives** (`[u8;20]`, `[u8;32]`,
  `u64`, `Vec<u8>`). Each side adapts to its native types (alloy in the
  wrapper, a consumer's own in consumers). CI enforces the dependency
  boundaries (tree check: `reth*` only under `silt-node`/`silt-exex`).
  **Amended (2026-12-09, D17): the cache's optional `yevm` adapter feature
  is gone; no silt crate depends on yevm.**
- **D5 — Ack discipline:** the ExEx emits `FinishedHeight` only after the
  frame is in its local bounded spool (ring, default 128 blocks), never
  gated on subscriber liveness — reth retains un-acked notifications in
  its WAL, so a slow consumer must never become a node-disk incident.
  Subscribers behind the spool get `GapTooOld` and cold-rebuild.
- **D6 — Multi-block `ChainCommitted` segments fold** into one cumulative
  diff (`span_start..number`, last-write-wins); per-block `HeadLite` and
  receipts ride inside the frame so historical heads/receipts survive the
  fold.
  **Amended (2026-11-13): capped at `max_span` blocks (default 32).** A
  node catching up after a restart hands over hundreds of blocks per
  notification; one fold of 415 blocks was 78k accounts in one frame.
  Longer segments split into diffs of at most `max_span` blocks, each
  carrying only the keys its own blocks touched (the bundle's per-block
  reverts) with values at its last block (the bundle reverted to it).
  Applied in order they equal the whole fold. If the reverts don't name
  every changed account, the segment folds whole as before. `0` turns
  the cap off.
- **D7 — The wrapper is a thin pin, not a fork:** stock reth node builder
  + `install_exex`, same CLI/datadir as stock reth; target ≤200 LoC for
  main + glue. Upgrading reth = bump the pin, fix compile, rerun gates.
  All silt logic lives in the **`silt-node` library**, installed with two
  builder calls (`install_exex("silt", … run_exex(ctx, cfg))` +
  `extend_rpc_modules(… rpc_module(provider))`), so any reth node — the
  stock-executor `silt-exex`, or a node with its own executor — carries
  the same capabilities. The reth pin is one workspace dependency; a host
  must build against that same reth (one binary can't mix reth versions),
  so the pin follows yevm-node's reth rev (currently v2.11.0, `b9abbcc`) and only
  moves forward with it.
  **Amended (2026-12-09, D17): silt sets the pin and its hosts follow it.**
- **D8 — Path-directed multiproofs ride reth's RPC server, not the feed.**
  Resolving a partial trie's stubs (mpt-lab PTRIE.md §8) needs proofs for
  **pre-hashed** trie keys so the caller can steer the walk to a chosen
  nibble path; `eth_getProof` keccaks raw keys server-side and so cannot
  express that read. The wrapper registers `silt_multiproof(targets:
  [hashedAddress, [hashedSlotProbe]], block?: hash)` via the node
  builder's `extend_rpc_modules`, backed by in-process
  `StateProofProvider::multiproof`, returning path-keyed RLP nodes in a
  reth-free JSON shape (consumers hash-verify every node anyway). It is
  served on whatever transports reth's own `--http/--ws/--ipc` flags
  enable — no flags, no endpoint — and the silt feed (D1) stays
  push-only. State is pinned by block hash (`null` = latest); historical
  blocks resolve through reth's revert overlay and get costlier with
  distance from tip, same constraint as `eth_getProof`.
- **D9 — Cache misses take a binary lookup fast path, on its own
  socket.** A consumer reads state only at the tip; the feed keeps its
  cache current, so only misses leave the process, and each one used to
  pay HTTP + JSON + hex per key. The ExEx serves a request/response
  lookup protocol on a **separate listener** (`lookup_bind`, default
  `127.0.0.1:8586`; empty string disables it; never defaults to
  `0.0.0.0`). It is a fast path only: JSON-RPC stays the fallback for
  every failure mode (D2). Wire rules:
  - **Handshake** = the feed's: `Frame::Hello` both ways (postcard,
    exact `VERSION` match, server first), `Refused` + close on mismatch;
    then the connection switches to lookup frames. The lookup layout is
    covered by the same `VERSION`. It was `0` at D9 and is `1` since D10
    (op 4, status 5); any change to either protocol bumps it.
  - **Lookup frames**: the same `u32` LE length prefix, then a fixed
    little-endian layout (`silt_wire::lookup`, hand-written, reth-free):
    no postcard/serde/varints on the hot path, and request decoding is
    zero-copy and allocation-free (fixed offsets, borrowed slices).
    Integers are LE; 32-byte words are opaque arrays exactly as in
    `BlockDiff` (U256 values big-endian). Refinements over the first
    sketch: the response opens with the request's own 8-byte prefix
    (`op, flags, count, id`), so it is self-describing (decoding Account
    results needs `INLINE_CODE`) and both directions route on the same
    bytes; `status` moves to byte 8, followed by 3 reserved zero bytes so
    `server_us`/`read_number` sit naturally aligned (56 B vs 52 B); and
    an account's existence is folded into `item_status` (`Ok`/`Absent`)
    instead of a separate `exists` byte.

    ```
    request  (40 B header): u8 op | u8 flags | u16 count | u32 id | [32] pin_hash | count × item
      items: Account [20] addr | Storage [20] addr,[32] slot | Code [32] code_hash
    response (56 B header): u8 op | u8 flags | u16 count | u32 id      (the request's own prefix)
                            | u8 status | [3] reserved=0 | u32 server_us
                            | u64 read_number | [32] read_hash | count × result
      results (u8 item_status first, then fixed-size payload):
        Account: status, u64 nonce, [32] balance, [32] code_hash   (73 B)
                 [+ u32 code_len, code   iff flags.INLINE_CODE]
        Storage: status, [32] value                                (33 B)
        Code:    status, u32 len, bytes
    ```
  - **Ops** `Account = 1`, `Storage = 2`, `Code = 3` (0 is never valid,
    so a zeroed frame is a `BadRequest`). **Flags**: bit 0 =
    `INLINE_CODE` (Account only); any other bit, or `INLINE_CODE` on
    another op, is a `BadRequest` — unknown flags are never ignored.
    `count = 0` is a valid ping: it resolves the pin and returns the
    `(read_number, read_hash)` it would read at.
  - **No code / missing account**: the code hash on the wire is
    **always `KECCAK_EMPTY`** for "no code" (reth's `bytecode_hash: None`
    is normalized), never zero — the same convention as the cache's store
    and the account trie. A missing account answers item status `Absent`
    with nonce 0, balance 0, `KECCAK_EMPTY`, `code_len` 0, which is what
    `eth_get{Balance,TransactionCount,Code}` return; `Ok` means the
    account exists, so callers can tell empty from nonexistent (RPC
    can't). Storage: a missing slot reads as zero with status `Ok`
    (`Absent` is never sent for storage). Code: `KECCAK_EMPTY` answers
    `Ok` + empty without a read; an unknown hash answers `Absent`. Code is
    immutable per hash, so clients may cache `Code` results forever.
  - **Statuses.** Frame: `Ok 0`, `UnknownBlock 1`, `BadRequest 2`,
    `Internal 3`, `Busy 4`, and `TooLarge 5` (since D10). Any non-`Ok` frame carries `count = 0`, zero
    `read_number`/`read_hash`, and no results. Item: `Ok 0`, `Absent 1`,
    `Error 2`. `Ok` and `Absent` both mean the payload is valid; on
    `Error` (one key's read failed, the others still answer) the payload
    is zeroed and must be ignored. `Busy` means "not attempted": retry
    later or use the fallback.
  - **Limits** (wire constants, both sides): `MAX_ITEMS = 1024` per frame
    (Account, Storage); `MAX_CODE_ITEMS = 64` for `Code` and
    `Account + INLINE_CODE`; `MAX_REQUEST_BYTES = 40 + 1024 × 52 = 53 288`;
    `MAX_RESPONSE_BYTES = 16 MiB` (64 × a 256 KiB contract still fits,
    10× headroom over EIP-170; a response that would exceed it answers
    `TooLarge`, which was `Internal` before D10); `MAX_INFLIGHT = 256`
    requests per connection. (D10 raises `MAX_REQUEST_BYTES` for proof
    frames.) A length
    prefix below 8 or above `MAX_REQUEST_BYTES` closes the connection
    (the stream can't be trusted); a frame with a readable `op`+`id` that
    fails any other check answers `BadRequest` with the id echoed.
  - **Pinning.** Every request carries a block hash; all zeros = the
    source's "latest" (the node: its canonical head, including blocks
    executed but not yet persisted; the read-only harness: the state
    frontier). A non-zero pin must be canonical (`block_number(hash)` and
    `block_hash(number) == hash`); unknown, non-canonical (incl. the
    pending block), pruned (`StateAtBlockPruned`,
    `InsufficientChangesets`) or not-yet-readable hashes answer
    `UnknownBlock` — never stale data. Every `Ok` response names the
    `(read_number, read_hash)` it read at; all items in one frame come
    from one state view at that block. A consumer pins to its cache head;
    when reth is a block ahead, the read goes through reth's in-memory
    overlay one block back — expected. A pin that loses canonicality
    mid-request may still return that block's post-state; the consumer's
    D3 drop-to-cold discards it.
  - **In flight / backpressure.** Requests carry a client-chosen `u32`
    id; responses may come back in any order. A request is in flight from
    decode until its response is *built*; at most `MAX_INFLIGHT` per
    connection. One beyond that is answered `Busy` at once, without a
    read, and so is any request arriving while the server-wide work queue
    (4096 jobs) is full. Because the slot frees before the answer can
    reach the client, a client that keeps at most `MAX_INFLIGHT`
    outstanding never sees `Busy` from the cap; `Busy` means misuse or
    overload. Frames not yet on the socket are bounded separately
    (`MAX_INFLIGHT + 64` per connection, answers and `Busy`/`BadRequest`
    alike): when a client stops reading, the server stops reading its
    requests (TCP pushes back) and the write deadline then drops the
    connection.
  - **`server_us`** (u32, saturating) = server time from request decode
    to response encode (queue wait + provider open + reads + encode), so
    a client separates transport (round trip − `server_us`) from database
    time.
  - **Threading.** One accept task; per connection a reader task (frame
    read with a deadline, header validation, `Busy` decisions, dispatch)
    and a flusher task that only handles backpressure. Reads run on a
    **dedicated pool** of `lookup_workers` OS threads (default 16) fed by
    a bounded queue — never on async workers, never on the ExEx
    notification loop, and not on tokio's blocking pool, which reth's own
    RPC shares (D5). The worker that built an answer writes it to the
    socket itself with a non-blocking write — no hop to a writer task —
    and concurrent answers are *combined*: a sender that finds the
    socket busy leaves its frame in an inbox that the active writer
    drains into one vectored write (`silt_wire::lookup::FrameWriter`,
    used by the client too). Only bytes the socket can't take now wait
    for the flusher, which waits for writability under the write
    deadline. (Measured: removing the hop and the per-answer lock convoy
    took `server_us` at 256 in flight from ~2.2 ms to ~25 µs;
    `docs/lookup-bench.md`.)
    A job opens **one state provider per request frame** (one MDBX read
    transaction + reth's overlay), reads every item in order, encodes the
    response and drops the provider: no provider or read transaction ever
    outlives a request, because a long-lived MDBX reader stops reth from
    reclaiming pages. The frame is the unit of consistency (one snapshot,
    one block) and of parallelism (frames run concurrently, items within
    a frame sequentially) — a client wanting I/O parallelism for cold keys
    keeps several smaller frames in flight rather than one huge frame.
    Deadlines: handshake 10 s, rest-of-frame 10 s, a full socket must
    drain within 10 s, idle 120 s between frames (clients ping every
    30 s). One INFO line at
    startup with the bind address; nothing per request above DEBUG.
  - **Why the feed stays push-only (D8).** Different shapes: bulk
    ordered push vs latency-critical small request/response. A 400 KB
    diff frame on a shared socket would put head-of-line delay in front
    of misses; the feed drops slow subscribers while lookups answer
    `Busy`; and a separate port can carry a separate bind/firewall policy
    (lookups on loopback only, the feed on a private interface).
  - **Reads go through reth's providers, never MDBX directly**: the
    node source uses `ctx.provider()` (`StateProviderFactory`:
    `chain_info` → `state_by_block_hash`, so canonical in-memory blocks
    are visible); the read-only harness uses `open_read_only` + the
    overlay pinned at the state frontier. Both implement one small
    `StateSource` trait in `silt-node/src/lookup.rs`, so the server code
    is shared and testable without reth.
- **D10 — Proofs take the binary fast path too: op `Proof = 4` on the D9
  listener.** With D9, a consumer's state reads no longer need reth's
  database; the last reads that did were trie nodes for its state root.
  `silt_multiproof` (D8) answers them, but as JSON-RPC: hex doubles the
  bytes, and encoding, HTTP and parsing cost 17% of a block-sized proof
  and 30–52% of a single-account or single-slot fetch
  (`docs/proof-bench.md`). Those small fetches are what a consumer whose
  sparse trie is kept warm by the feed sends: it reveals only the nodes
  it hasn't seen. Op 4 carries exactly D8's read (pre-hashed,
  path-directed targets; reth's `StateProofProvider::multiproof`; the
  same nodes) in D9's framing, handshake, pinning, in-flight accounting
  and `server_us`. `silt_multiproof` stays for JSON consumers.
  - **Layout** (fixed LE, as D9; decoders validate every length and walk
    once without allocating):

    ```
    request:  40 B header (op = 4, flags = 0, count = account targets)
      item:   [32] hashed_address | u16 slot_count | [2] reserved=0 | slot_count × [32] hashed_slot
    response: 56 B header (count = storage tries in the answer)
              | u32 account_nodes | account_nodes × node
              | count × ( [32] hashed_address | [32] storage_root | u32 nodes | nodes × node )
      node:   u8 path_len (nibbles, ≤ 64) | ⌈path_len/2⌉ B packed path | u32 rlp_len (≥ 1) | rlp
    ```

    Paths are packed high nibble first; an odd path's last low nibble is
    0 (validated). The server sorts account nodes by path, storage tries
    by hashed address and their nodes by path, so answers are
    deterministic (a server guarantee, not validated). An empty path is
    the trie root: keccak(root node) is the block's state root, or the
    account's `storage_root`. Nodes are untrusted input: consumers verify
    every node by hash before use (D8). `count = 0` is a ping (no walk, no
    nodes). Duplicate targets merge.
  - **Limits**: at most `MAX_ITEMS` (1024) account targets and
    `MAX_PROOF_SLOTS` (4096) slots per frame, so `MAX_REQUEST_BYTES`
    becomes `40 + 1024 × 36 + 4096 × 32 = 167 976`. An answer above
    `MAX_RESPONSE_BYTES` (16 MiB) gets the new frame status **`TooLarge =
    5`** ("split the request"). It replaces `Internal` for oversized
    answers of every op.
  - **Tip pins only.** reth answers a pinned proof by building a revert
    overlay from its newest persisted state down to the pin, and its cost
    grows with the distance. Measured on the persisted-state path: a
    64-account proof takes 6 ms at the frontier, 0.10 s one block back,
    0.52 s at 16 and 0.79 s at 32 (4.2 s for a first block-sized walk at
    32). A proof-bench pin left 600 blocks behind took minutes per walk,
    until MDBX's 5-minute reader limit aborted one. So a pin more than
    `proof_max_depth` blocks (default 8, about a quarter second) below the
    source's latest answers `UnknownBlock`. Clients should prove at the
    head: `LATEST` or the hash the server just read at. Lookups (ops 1–3)
    keep D9's rule.
  - **Own threads.** A proof walk takes 0.2 ms to seconds, and a point
    read tens of µs, so proofs run on a separate pool (`proof_workers`,
    default 4; queue 64, `Busy` when full). Proofs can never queue ahead
    of lookups. The per-connection `MAX_INFLIGHT` and output accounting
    is shared with D9. As in D9, one state provider (one MDBX read
    transaction) per frame, dropped before the answer is sent.
  - **Version.** Op 4 and status 5 change the protocol, so `VERSION`
    goes from 0 to 1 (D9's rule). A v0 peer is refused at the handshake
    instead of meeting an unknown op or status mid-stream.
  - The client exposes it as `LookupClient::proof`, which rejects
    over-cap requests (`TooManyItems`) rather than splitting them, since
    merging partial proofs is the caller's business. Its own timeout
    (`proof_timeout`, default 5 s) applies, since a cold block-sized walk
    takes about a second.
- **D11 — A warm partial state trie, fed by the feed (silt-cache,
  feature `trie`).** A consumer that checks or computes state roots needs
  trie nodes. Proving every changed key per block costs a block-sized
  proof (57 ms warm, about 1 s cold in the node, `docs/proof-bench.md`).
  `WarmTrie` keeps the partial account trie, and the storage tries of the
  accounts it touched, across blocks. It applies each diff and
  recomputes the root, fetching only nodes it has never seen:
  - one batched op-4 request per diff, for the keys whose paths end in a
    stub, pinned at the trie's block;
  - path-directed probes for any stub an update still needs, such as the
    sibling a deletion's collapse merges with (a key padded from the
    stub's nibble path, D8).

  The trie is mpt-lab's `mpt-core` partial MPT (byte-exact, verified
  against mainnet there). Every node is hash-checked against its parent's
  reference before use. Revealed nodes are capped (`max_nodes`): past the
  cap, subtrees below `keep_depth` nibbles become stubs again, except
  nodes under 32 bytes, which their parent inlines. Storage tries
  untouched for `storage_ttl` blocks are dropped. A fetch that fails
  mid-update drops the trie to cold; the consumer reseeds it from a
  header's state root. reth-free: CI checks that `trie` pulls no reth.
- **D12 — Reorgs roll back; drop-to-cold is the fallback (2026-11-17).**
  Under D3 every reorg cost a consumer its whole cache and its warm trie,
  about five times a day on mainnet. Yet a reorg is almost always one
  block deep and only invalidates the keys its dropped blocks wrote
  (about 1,400 a block). The cache holds what it needs to undo them.
  - **Feed.** `Reorg { fork_number, fork_hash }` names the common
    ancestor F, the new chain's parent; the new chain's diffs follow from
    F+1. A revert without a new chain sends the same frame. The spool
    drops every diff above F. The publisher remembers each dropped
    block's `(number, hash)` with its fork (bounded like the spool), and
    `Subscribe` carries the hash of the consumer's tip: a consumer whose
    tip a reorg dropped gets `Reorg` at the deepest fork, then the spool
    from F+1, instead of a parent mismatch. Live subscribers rewind their
    replay bookkeeping to F, so a replacement block at a height they
    already passed is sent (before, it was skipped as a re-delivery).
  - **Store.** Applying a diff journals, for every key it writes or
    removes, the entry it replaced (or "absent": not held). A lazy fill
    journals "absent" under the block current when it lands.
    `rollback(F, hash)` needs the ring to hold F with that hash and the
    journal to reach back to F+1 on diff boundaries; it then undoes the
    journal newest-first, drops the heads above F and sets the tip to F.
    Anything else drops to cold. It is exact by construction: it restores
    what the store held at F, and a key it leaves absent is read at the
    new tip. Depth `reorg_depth`, default 64 blocks (about finality), at
    roughly 150 KB a block. Every rollback or clear bumps an epoch, and a
    lazy fill pinned before the bump is discarded. That also closes a
    race in D3: a fill pinned at a dropped block that landed after the
    clear stayed in the cache.
  - **Warm trie (D11).** Journals every leaf it replaces (account leaves,
    slot values), every storage trie it drops for a destroyed account,
    and its root before each diff. Rollback re-applies the old leaves
    newest-first. A node a collapse needs is fetched pinned at F: nodes
    are content-addressed, so any node unchanged since F verifies. The
    result must equal the journaled root at F, or the trie reseeds.
    Depth: the smaller of `reorg_depth` and `storage_ttl`.
  - **Events.** A rolled-back reorg emits `HeadEvent::Reorg { fork_number,
    fork_hash }` instead of `ChainBreak`: reads are coherent at F at
    once; work pinned above F should be cancelled.
  - **No version bump.** `Subscribe` and `Reorg` changed shape, but silt
    has no consumers outside our control, so the protocol isn't versioned
    yet (2026-11-17): the node and its consumers ship from the same silt
    commit, and `VERSION` stays at the value D12 shipped with (2). Start
    versioning when a consumer we don't deploy appears.
  - Not chosen: a server-built reorg diff (every key the dropped blocks
    touched, at its new-tip value, from the old chain's bundle reverts).
    It depends on reth's reverts being complete, which D6's cap found they
    sometimes are not, and the warm trie would have to fetch nodes at a
    dropped block.
- **D13 — Diffs carry read touches (2026-11-18, PLAN M6).** A diff also
  lists the accounts and slots its blocks *read* but did not write, with
  their values. A consumer's cache then holds what the chain is reading
  before a simulation asks for it. Each such key would otherwise be a
  miss: a round trip to the node, ~135 µs in M6's first run.
  - **Where reads come from.** The host's block executor reports the keys
    each block loaded. silt-node takes them through an optional hook
    (`run_exex_with_reads`, now `run_exex_with`); a host without one
    publishes empty read lists. In yevm-node, the executor's evm2 `CacheDB` holds every account
    and slot the block loaded, and the keys are taken from it at block end.
    They're keyed by (number, parent hash) in a bounded sink.
  - **Values come from the node's own committed state, not the
    executor** (until D15, which takes them from the engine's own
    execution, guarded by a ticket, and drops this read). The ExEx reads each key at the published block's post-state
    before publishing. Any execution on the same parent, even a simulation
    with state overrides, can only supply keys, never wrong values. Cost:
    ~2,000 reads per block on the ExEx thread, off the import path.
  - **What's left out.** Keys the span wrote, since the diff carries them,
    and slots of accounts the span destroyed. Reads of a folded span are
    the union over its blocks.
  - **Consumers.** Read touches land like lazy fills, never clobbering, and
    are undone by a rollback. They also refresh the last-read block of
    entries the store already holds, so keys the chain keeps reading are
    never evicted.
  - **Wire.** Two trailing fields on `BlockDiff`. postcard ignores trailing
    bytes, so older decoders read new frames unchanged. New decoders fall
    back to the old layout for frames from an older node. `VERSION` stays
    2 (D12's rule).
  - **Cost.** About 600 accounts and 1,450 slots read per block, about
    180 KB of frame, which takes the feed from ~260 KB to ~440 KB per
    block. The store keeps the chain's hot set for the eviction age
    (`DEFAULT_EVICT_AFTER_BLOCKS`, 2048 blocks from M6). The soft limit
    and `mem_usage` still bound and report it (runbook §11).
  - **Budget (2026-11-19; removed with the fill by D15).** Block read
    values are filled within `read_fill_budget_ms` (default 50). Keys past
    it are left out and counted, so a disk stall during a batch commit
    can't hold a diff back. One fill took 1.8 s before the budget existed.
- **D14 — Diffs carry pending read touches (2026-11-19, PLAN M6; the
  user's decision; opt-in since D16, on the node's own EVM config).**
  After D13 and the lookup view reuse, a miss costs
  ~57 µs on localhost (more across the rack) and silt misses ~2.3 times
  per transaction. Most misses are first reads by new transactions: keys
  no recent block read. Those are exactly what a simulator of pending
  transactions hits, so the node publishes what its pool's pending
  transactions read.
  - **Where.** The host runs a pool worker off the import path. In
    yevm-node, the "yevm-pending" ExEx hands each new head to one thread.
    That thread runs at nice 10 with the idle I/O class, since its reads
    are mostly cold page faults that must not queue ahead of import.
  - **What it does on each head.** It opens that block's state once. It
    runs up to 2,000 of the pool's best transactions with yevm on fresh
    overlays, in the next block's environment, for at most 500 ms, and
    records every account and slot read *with its value*. The keys go to
    `ReadTouchSink::add_pending`, at most 20,000 held.
  - **Publishing.** The diff of block N takes the touches read on its
    parent N−1. It skips the ones block N wrote, since the diff carries
    their new values. Unwritten, their value at N−1 is their value at N,
    so they're published with no read at all.
    - Touches read on any other head (a late pass, a fork) are dropped.
    - A key published within the last 64 blocks isn't published again.
      Consumers hold it, and the diffs keep its value current. Re-sending
      after that keeps it from aging out while the pool keeps reading it.
  - **Why values from the worker are fine here (unlike D13's keys).** The
    worker reads the node's own state, never a caller's, so no RPC path
    can inject values.
  - **Wire.** The same `read_accounts` / `read_storage` fields carry them.
    Their meaning ("keys the span didn't write, valued at `number`") fits
    as it is.
  - **Stats.** The ExEx's "silt: read touches" line covers the passes,
    transactions run, ms per pass, keys collected, dropped at the cap,
    stale, skipped as recent, and handed to diffs, and the pending touches
    published. `silt.toml pending_reads = false` turns the worker off.
  - Not chosen: reusing reth's prewarm. Its results live inside the
    engine's payload processor, cover only the block's own transactions,
    and aren't exposed.
- **D15 — Publish at execution (2026-11-21, PLAN M6; the user's
  decision).** The node's log over 7,426 blocks (2026-11-20/21) showed a
  block reaching the feed 176 ms (p50) / 2.3 s (p99) after the engine had
  executed and validated it. Two steps added up to that:
  - **Waiting for the consensus client: 114 ms / 2.2 s.** An ExEx only
    hears about canonical blocks, so silt waited for `forkchoiceUpdated`.
  - **Canonical to publish: 63 ms / 1.05 s, worst 8.3 s.** reth's ExEx
    manager writes every notification to its WAL, with an fsync, before
    delivering it. silt then read the D13 values back through the
    provider: 16–48 ms on average, up to 3 s on SATA.

  Meanwhile the node serves the block's state from memory as soon as it is
  validated, and writes it to its database ~50 blocks later. The goal: silt
  has the block before anything touches the disk.
  - **Where it comes from.** reth's engine emits
    `CanonicalBlockAdded(ExecutedBlock)` right after it executes and
    validates a block above the canonical head, state root included. That
    is before it answers `newPayload`. The block's receipts and state
    changes come with it, in memory.
    - The host forwards these events to the ExEx. yevm-node subscribes to
      `engine_events` after launch.
    - The ExEx builds the diff with `mapping::diff_from_executed`, the same
      fold as for a committed chain, and publishes it at once.
    - No WAL, no wait for `forkchoiceUpdated`, no disk read.
  - **Only continuing the published chain.** An early block is published
    only if its parent is the last block published. After a start, the
    first diff always comes from the ExEx.
  - **The ExEx stays the backstop.** It still publishes whatever the early
    path didn't: a skipped event, or blocks synced from the network after
    a restart. It still splits catch-up segments and acks `FinishedHeight`.
    A committed block already published early, with the same number and
    hash, is skipped.
  - **An early block that doesn't become canonical.** Suppose the ExEx
    commits a block at a height already published with another hash,
    because the consensus client chose a sibling. silt then sends `Reorg`
    to the fork below it, and then the committed block: D12's rollback.
    The same happens when an ExEx reorg drops early blocks above the old
    tip. Over the 7,426 blocks measured, every block validated above the
    head became canonical.
  - **Read values from the engine's own execution (replaces D13's fill and
    its budget).**
    - The executor already holds every value it loaded. After the block,
      its cache holds the block's post-state. For a key the block didn't
      write, that is also the value before it.
    - The executor hands keys *with values* to the sink, so nothing is
      read back.
    - **D13's guarantee that no caller can inject values now rests on a
      ticket.** `ReadTouchSink::expect` runs in `context_for_payload`,
      which only the engine's payload validator calls. It leaves a
      per-thread ticket naming (number, parent, transactions); since D16,
      (number, block hash).
    - reth creates the executor for that payload right after, on the same
      thread, and the executor claims the ticket. At the end it reports
      the block it actually executed, and the sink accepts values only
      when that matches the ticket.
    - RPC executions never call `context_for_payload`, so they never hold
      a ticket.
    - `read_fill_budget_ms` is gone. Remove it from `silt.toml`: unknown
      fields are an error.
  - **Wire.** Unchanged: the same `Diff` and `Reorg` frames. `VERSION`
    stays 2.
  - **Config and stats.**
    - `early_publish` (default true); false restores ExEx-only
      publishing.
    - The "silt: publish" stats line, every 300 blocks, counts diffs by
      path: early, ExEx, and committed blocks skipped as already published.
    - It also counts early blocks skipped for not continuing the chain,
      early blocks dropped by a reorg, and the lag from the engine event to
      publish (average and max).
  - Not chosen yet:
    - Publishing at the end of execution, before the state-root check.
      That would save the state-root time, but a block that then failed
      validation would already be out. Measure first.
    - Starting D14's pool worker from the early event too, which would
      give it ~176 ms more per block.
- **D16 — silt on stock reth alone (2026-11-23; the user's decision).** The
  node silt ships with, `silt-exex`, is stock reth v2.11.0 running its own
  evm2 executor, with no dependency on yevm. It switches with stock reth on
  the same datadir, in both directions. Three changes get it there:
  - **Read touches (D13) on the stock executor.** `silt_node::evm::
    SiltEvmConfig` is reth's `EthEvmConfig`, unchanged, with one addition.
    The EVM the engine executes a payload with reads its state through a
    `Recording` database. `Recording` notes every account and slot the
    block loads from below evm2's own state, with its value, and files
    them in the sink when the EVM is dropped at the end of the block.
    - **Which EVM records.** `context_for_payload`, which only the
      engine's payload validator calls, leaves a ticket for the payload's
      (number, hash) on its thread. The EVM created next on that thread
      claims it: the block's own EVM, created right after, in the same
      function. An EVM whose block number differs from the ticket's
      records nothing and is counted as `mismatched`.
      `context_for_block` clears any ticket, since blocks synced from the
      network carry no read touches. RPC calls, prewarm workers and the
      payload builder never hold a ticket and run unwrapped.
    - **Values.** Everything the block loads from below its own writes is
      the parent's state. For a key the block doesn't write, that is also
      its value at the block, and the ExEx drops written keys. No caller's
      overrides can reach it. A failed read files nothing. Repeats are
      merged once.
    - **reth 2.11's prewarm reuse is covered.** Before the engine reuses a
      speculative result, it re-reads every key that result depended on
      through the block's own database (`PrewarmResults::take_valid`).
    - **Not covered: blocks with a block-level access list (EIP-7928).**
      reth's parallel BAL path spreads such a block over several EVMs,
      and only the first records. Those blocks would carry fewer read
      touches, never wrong ones. None exist on mainnet yet.
    - **Cost on the engine path:** one `Vec` push per state read, plus
      moving the two vectors into the sink when the block ends. That move
      is the "file µs" in the stats line. The conversion runs on the ExEx
      thread.
    - Keyed by (number, block hash), not (number, parent, transactions
      digest): the engine checks the payload's hash against the block it
      executes, so no transaction has to be hashed on the engine thread.
  - **Early publishing (D15) in `silt-exex` too.** It forwards the
    engine's events after launch, as yevm-node does.
  - **Built like stock reth.**
    - The same `main`: the jemalloc allocator, the account-extension
      guard, the SIGSEGV handler, `EthereumBackfill`.
    - The same default features: jemalloc, asm-keccak,
      keccak-cache-global, gmp, js-tracer, otlp, portable. `jit` is left
      out: evm2's JIT is off at runtime unless `--jit`, and building it
      needs LLVM.
    - reth's `release` and `maxperf` profiles.
    - New lock entries are pinned to reth's own lock. That moved eight icu
      crates back, from 2.4 to reth's 2.3, for js-tracer's boa.
  - **D14 opt-in, in silt-node.** `pending_reads` (default false) starts
    `silt_node::pending`'s worker from the silt ExEx. It runs on the
    node's own EVM config (`ctx.evm_config()`, stock evm2 in silt-exex),
    not on yevm.
    - On each canonical head it runs up to 2,000 of the pool's best
      transactions for at most 500 ms, each on the head's state, with
      nothing committed.
    - They run in reth's own predicted next-block environment
      (`speculative_next_evm_env`, the one reth's pool prewarming uses),
      with nonce and balance checks off.
    - It records each key once, with its value, through a database
      wrapper that also enforces the pass budget.
    - The thread runs at nice 10 with the idle I/O class, off the import
      path.
    - The sink keeps D14's rules: the next diff takes what was read on its
      parent, a 64-block resend window, at most 20,000 keys.
    - Off by default, because it is extra execution on the node.
  - **The engine's thread only moves vectors.** `Recording` files its raw
    reads (`ReadTouchSink::put_deferred`). The conversion to wire values
    and the per-block cap run when the ExEx takes them.
  - **Wire.** Unchanged. `VERSION` stays 2.
- **D17 — silt knows no executor but reth's (2026-12-09; the user's
  decision).** silt extends a reth node; which executor that node runs is
  the node's business. No silt crate depends on yevm, with any feature.
  - **Out of silt-cache:** the `yevm` feature, with its `Chain` adapter,
    the `sim` timing module and the `replay` and `sim` examples. They are
    consumer code and live with the consumer: yevm's `yevm-node` crate
    (`SiltChain`, `sim`, and the tools `silt-replay`, `silt-sim` and
    `sim-bench`). The cache keeps its Chain-shaped API (T2.4), which is
    all an adapter needs: the move changed no public item of silt-cache.
  - **Read touches on any executor.** `SiltEvmConfig<C>` wraps any reth
    EVM configuration (`ConfigureEvm` that is also
    `ConfigureEngineEvm<ExecutionData>`), `EthEvmConfig` by default. It
    hands every method to the inner configuration and puts `Recording` in
    front of the database of the EVM the engine executes a payload with
    (D16's ticket, unchanged). A node with another executor wraps that
    executor's configuration; it needs no recorder of its own.
  - **The reth pin is silt's.** A host builds against silt's reth rev, so
    a reth bump lands here first and the host follows with its silt rev
    (D7 had it the other way round).
  - **Wire.** Unchanged. `VERSION` stays 2.

## 1. Architecture

```
            reth (library, pinned)                     other machine OK
 ┌───────────────────────────────────────┐           ┌──────────────────────────┐
 │ silt-exex / any node + silt-node │           │ consumer                 │
 │  node builder ── install_exex ──┐     │           │ ┌──────────────────────┐ │
 │                                 ▼     │    TCP    │ │ silt-cache      │ │
 │  ChainCommitted/Reorged → BlockDiff ──┼─ frames ──┼▶│ client → validate →  │ │
 │        │ (fold span, receipts, heads) │  (push +  │ │ apply → state maps   │ │
 │        ▼                              │ Subscribe)│ │   │ miss              │ │
 │  spool(128) ──ack──▶ FinishedHeight   │           │ │   ▼                  │ │
 │  lookup server (D9) ◀─────────────────┼─ req/resp ┼─┤ lookup (pinned) ─┐   │ │
 └───────────────────────────────────────┘  :8586    │ │ eth_* RPC fallback ◀┘│ │
                                                     │ └──────────┬───────────┘ │
                                                     │   Chain-shaped API       │
                                                     │   (adapter: consumer's)  │
                                                     └──────────────────────────┘
```

## 2. Wire protocol (v0)

Frames (postcard-encoded enum, `u32` LE length prefix):

- `Hello { magic, version, chain_id, genesis_hash, tip }` — both directions
  first; any mismatch → close with `Refused { reason }`.
- `Subscribe { from: Option<u64>, parent_hash: Option<Word> }` —
  client→server; `None` = from tip. `parent_hash` is the hash of block
  `from - 1`, the client's tip, so the server can tell a tip that a reorg
  dropped (D12).
- `Diff(BlockDiff)` — server→client.
- `Reorg { fork_number, fork_hash }` — server→client: everything above
  the fork was replaced; the new side's diffs follow from
  `fork_number + 1` (D12). Before D12 the frame named only the new tip.
- `Heartbeat { height, spool_depth }` — server→client, ~10 s.
- `GapTooOld { oldest_available }` — server→client answer to an
  unserviceable `Subscribe`.

```rust
pub struct HeadLite {            // enough to build a sim env for N+1
    pub number: u64, pub hash: [u8;32], pub parent_hash: [u8;32],
    pub timestamp: u64, pub basefee: [u8;32], pub gas_limit: u64,
    pub coinbase: [u8;20], pub prevrandao: [u8;32],
}
pub struct BlockDiff {
    pub span_start: u64,                      // == number for single blocks
    pub number: u64,                          // tip of span
    pub hash: [u8;32], pub parent_hash: [u8;32], // parent of span_start
    pub heads: Vec<HeadLite>,                 // one per block in span
    pub accounts: Vec<([u8;20], Option<AccountChange>)>, // None = destroyed
    pub storage: Vec<([u8;20], [u8;32], [u8;32])>, // presence = written (0 incl.)
    pub code: Vec<([u8;32], Vec<u8>)>,        // new bytecode by code hash
    pub receipts: Vec<(u64, [u8;32], Vec<ReceiptLite>)>, // per block in span
}
pub struct AccountChange { pub balance: [u8;32], pub nonce: u64, pub code_hash: [u8;32] }
```

### 2.1 Lookup protocol (D9, `silt_wire::lookup`)

Separate listener (`lookup_bind`, default `127.0.0.1:8586`). Connection
setup is the feed's `Hello` exchange (server first, postcard, exact
version); after it, both directions carry only lookup frames: `u32` LE
length + a fixed little-endian body. Byte offsets:

| Request field | Offset | Size | Notes |
|---|---|---|---|
| `op` | 0 | 1 | 1 Account, 2 Storage, 3 Code, 4 Proof (D10) |
| `flags` | 1 | 1 | bit 0 `INLINE_CODE` (Account only); other bits must be 0 |
| `count` | 2 | 2 | items; 0 = ping (resolve the pin only) |
| `id` | 4 | 4 | client-chosen, echoed |
| `pin_hash` | 8 | 32 | block hash; all zeros = latest |
| items | 40 | count × 20 / 52 / 32 | `addr` / `addr,slot` / `code_hash` |
| Proof items | 40 | count × (36 + 32 × slots) | `hashed_address [32], slot_count u16, reserved [2]=0, slots [32]…` |

| Response field | Offset | Size | Notes |
|---|---|---|---|
| `op` | 0 | 1 | echoed |
| `flags` | 1 | 1 | echoed (results are self-describing) |
| `count` | 2 | 2 | = request count if Ok (Proof: storage tries), else 0 |
| `id` | 4 | 4 | echoed |
| `status` | 8 | 1 | 0 Ok, 1 UnknownBlock, 2 BadRequest, 3 Internal, 4 Busy, 5 TooLarge |
| reserved | 9 | 3 | zero |
| `server_us` | 12 | 4 | decode → encode, server side |
| `read_number` | 16 | 8 | block actually read (0 unless Ok) |
| `read_hash` | 24 | 32 | its hash (zeros unless Ok) |
| results | 56 | … | in request order |

Results start with `item_status` (0 Ok, 1 Absent, 2 Error):
Account `status, nonce u64, balance [32], code_hash [32]` (73 B), plus
`code_len u32, code` when `INLINE_CODE`; Storage `status, value [32]`
(33 B); Code `status, len u32, bytes`. "No code" is always `KECCAK_EMPTY`;
a missing account is `Absent` with zeroed fields; a missing slot is `Ok`
with zero. Proof (D10) answers have no per-item results: `u32
account_nodes`, the account nodes, then `count` × (`hashed_address [32],
storage_root [32], u32 nodes`, the nodes). A node is `path_len u8 (≤ 64
nibbles), packed path (high nibble first), rlp_len u32 (≥ 1), rlp`. Limits:
1024 items (64 for code-carrying ops; 4096 slots per Proof frame),
167 976-byte requests (a full Proof frame), 16 MiB responses
(`TooLarge` beyond), 256 requests in flight per connection.

## 3. Milestones

### M0 — Scaffolding and wire

- **T0.1** `git init`; workspace; `scripts/ci.sh` (fmt, `clippy -D
  warnings`, test, dependency-tree boundary check per D4).
- **T0.2** `silt-wire`: types above, postcard codec, framing
  read/write helpers (tokio `AsyncRead/Write`), handshake constants.
- **T0.3** Fixture + property tests: round-trip 10k random frames;
  handcrafted fixtures for the three sharp corners — destroyed account,
  zero-value storage write, folded 2-block span.

**Gates:** G0.1 CI green. G0.2 round-trip property test passes. G0.3 tree
check enforced and failing-by-construction test documented (put a `reth`
dep in `wire` on a branch once, watch CI fail, record it).

### M1 — ExEx wrapper (`silt-exex`)

- **T1.0 VERIFY (blocking):** pin reth to the exact version the deployed
  node runs (v2.5.1 at time of writing). Against that tag confirm: node
  builder + `install_exex` signature; `ExExNotification` variants and
  whether `ChainReorged` carries the new chain; `ExecutionOutcome` /
  `BundleState` field shapes (present-side account info, storage slots,
  new bytecode, receipts); `FinishedHeight` + WAL retention semantics.
  Record findings in `docs/reth-notes.md` (yevm-notes style: every claim
  with a file/line reference into the pinned tag).
- **T1.1** Wrapper main: stock node builder + `.install_exex("silt",
  …)`; identical CLI/datadir semantics to stock reth.
- **T1.2** Mapping `ChainCommitted → BlockDiff`: fold span last-write-wins;
  accounts incl. deletions; storage incl. zero-writes; code table;
  `HeadLite` + receipts per block. `ChainReorged`/`ChainReverted` →
  `Reorg` frame (+ the new segment's `Diff` for Reorged).
- **T1.3** Spool ring (default 128) + D5 ack discipline; dedupe re-delivered
  notifications after wrapper restart by `(number, hash)` (reth replays
  un-acked WAL entries). Heartbeat every 10 s.
- **T1.4** TCP server: handshake, multi-subscriber fan-out (frames are
  `Arc`'d), `Subscribe{from}` replayed from spool, `GapTooOld` past it;
  per-subscriber bounded send queue — overflow disconnects that subscriber
  (it reconnects and catches up from the spool). Graceful shutdown.
- **T1.5** Config: one `silt.toml` section for the wrapper (bind
  address, spool depth, heartbeat period) read next to reth's own flags;
  env-free, secret-free.
- **T1.6** `silt_multiproof` endpoint (D8): jsonrpsee namespace `silt`
  merged through `extend_rpc_modules`; the handler clones the node
  provider and runs the MDBX-walking `multiproof` under
  `spawn_blocking`, mapping the result to nibble-path-hex → RLP-hex maps.

**Gates:** G1.1 mapping unit tests green on synthetic
notifications (incl. selfdestruct + span fixtures). G1.2 end-to-end on a
`--dev` chain: mined txs produce frames; bytes/block and commit→frame
latency recorded. G1.3 WAL safety: run N blocks with no subscriber —
`FinishedHeight` advances, node disk/WAL bounded, spool capped at 128.
G1.4 wrapper kill/restart mid-stream: no duplicate or missing heights
observed by a subscriber (dedupe works).

### M2 — Consumer cache (`silt-cache`)

- **T2.1** Client: connect/handshake, auto-reconnect with backoff,
  `Subscribe{from: last+1}`; liveness = no frame for 30 s **and** RPC tip
  advanced → force reconnect. Validated stream: monotonic heights,
  `parent_hash == carried.hash`, else chain-break signal.
- **T2.2** Store: concurrent maps — whole accounts (balance/nonce/code),
  storage cells, code by hash, recent `HeadLite` ring — plus a per-owner
  slot index (destroyed accounts drop account **and** held slots) and the
  D3 provenance bit per entry. Apply = upsert before the new head is
  published to the consumer's head stream.
- **T2.3** Lazy fallback: JSON-RPC reads pinned at the current block hash;
  whole-account resolution on any account-ish miss (the yevm-notes
  finding: balance/nonce/code misses all want the full account — cache
  whole accounts); single-flight dedupe of concurrent misses.
- **T2.4** Public API, Chain-shaped: `async fn account(&Acc20) -> Account`,
  `async fn storage(&Acc20, &B256) -> B256`, `async fn head(u64) ->
  HeadLite`, `async fn block(u64) -> BlockLite (RPC passthrough)`, plus
  `fn heads(&self) -> impl Stream<Item = HeadEvent>` (NewHead / ChainBreak).
  **Optional `yevm` cargo feature** ships the pair, because in yevm `Chain`
  and `State` always walk together: `impl yevm::Chain for Cache`
  (1:1 over the four reads) **and** an overlay helper `fn overlay(&self) ->
  yevm::Cache` — a fresh per-sim `State` whose misses read through the
  cache, so `Executor::run(tx, head, &mut cache.overlay(), &cache)`
  works out of the box. Core crate
  still compiles without yevm.
  **Amended (2026-12-09, D17): the `yevm` feature left silt-cache; the
  adapter is `SiltChain` in yevm's `yevm-node` crate, and G2.3's replay is
  its `silt-replay`.**
- **T2.5** Drop-to-cold (D12: a `Reorg` frame rolls back first, and
  drops only if it can't): on Reorg frame / parent mismatch / `GapTooOld` /
  decode error → clear store, resubscribe at tip, emit `ChainBreak` so the
  consumer can cancel in-flight work. Feed-down semantics: no head events
  are emitted while disconnected; reads stay valid for the last coherent
  block (RPC pinned to its hash). Eviction: background sweep of entries
  unread for K blocks (default 64) — the RSS bound.
- **T2.6** Observability: one INFO line per applied block (height, span,
  accounts/slots applied, apply µs), ERROR on every chain break with cause.
- **T2.7** Config: builder-style `CacheConfig { feed_addr, rpc_url,
  evict_after_blocks, liveness_timeout }` — a plain struct, no file format
  imposed on embedders.

**Gates:** G2.1 unit fixtures: destroyed account, span fold, zero-write,
reorg-drop, eviction. G2.2 integration vs `--dev` node: ≥200 mined blocks,
after each block **every** diff-applied key equals the RPC answer at that
block — 0 mismatches. G2.3 compatibility smoke (behind the `yevm`
feature): replay one real tx through `Executor::run(tx, head, &mut
cache.overlay(), &cache)` — the paired usage; status/gas match the
receipt. G2.4 kill-tests: kill the wrapper
mid-stream → consumer reconnects or cold-rebuilds; no panic, no stale
read served for a new head.

### M3 — Live-node equivalence + soak

- **T3.1** Verifier (example bin in `silt-cache`): subscribe to the
  live node; per block, compare all diff-applied keys against RPC at that
  block (rate-limited sweep); record mismatches, commit→frame→applied
  latency, frame bytes, RSS.
- **T3.2** 24 h window on the live node.
- **T3.3** `docs/runbook.md`: build, run the wrapper **in place of** stock
  reth (same datadir/flags), firewall/bind guidance (D1), rollback = stop
  wrapper / start stock reth, upgrade procedure (bump pin → gates).

**Gates:** G3.1 24 h, **0 mismatches**, report with p50/p99 latencies and
bytes/block committed to `docs/`. G3.2 mid-window kill/restart of either
side → degrades and recovers cleanly (no missed-head accounting). G3.3
runbook reviewed by operator before first run against the production node.

### M4 — Lookup fast path (D9)

- **T4.1** `silt_wire::lookup`: ops/flags/status constants and limits;
  request builder + zero-copy, allocation-free request decoder; response
  builder (patches `count`/`server_us`/length at finish) + zero-copy
  response decoder; length-prefixed read helpers with explicit caps.
  Unit tests per layout corner plus property tests (T0.3 style): 10k
  random request/response round-trips; every truncation of a valid frame
  and every oversized count/length rejected.
- **T4.2 VERIFY** at the pinned reth tag (`docs/reth-notes.md`):
  `ExExContext::provider`, `StateProviderFactory::{latest,
  state_by_block_hash}`, `BlockNumReader::{chain_info, block_number}`,
  `BlockHashReader::block_hash`, `AccountReader::basic_account`,
  `StateProvider::storage`, `BytecodeReader::bytecode_by_hash`; how
  unknown/non-canonical/pending/pruned hashes surface; the read-only
  open (`open_read_only`, `ReadOnlyConfig`, runtime sizing, state
  frontier, RocksDB secondary directory).
- **T4.3** `silt-node/src/lookup.rs` (was `silt-exex`, see T4.7): `StateSource`/`StateView` traits; the
  node source over `ctx.provider()`; the server (handshake, reader/writer
  tasks, dedicated worker pool, deadlines, `Busy`), spawned from `run()`
  next to the publisher. Config `lookup_bind` (+ `lookup_workers`).
  Tests drive the shared server with an in-memory source: pipelining and
  out-of-order answers, `Busy` at the in-flight cap, `UnknownBlock`,
  `BadRequest`, handshake refusal, deadlines.
- **T4.4** `silt-cache`: `LookupClient` (one connection, ≤256 in flight,
  supervisor reconnect with backoff, per-request timeout, 30 s ping) and
  `LookupFallback: Fallback` — `account_at` (inline code) and `storage_at`
  over lookup, everything else and every failure via the inner
  `HttpFallback` (D2); `UnknownBlock` errors like RPC would.
  `CacheConfig::with_lookup(addr)`. Mock-server tests: pipelining with
  out-of-order answers, reconnect, fallback on refusal/timeout/`Busy`/
  `Internal`/item `Error`.
- **T4.5** Read-only harness `lookup-ro` (silt-node example): opens a live
  datadir read-only (1-thread reth pools, monitored `ReadOnlyConfig`,
  RocksDB secondary kept out of the datadir), serves the same protocol
  with the same server code, "latest" = state frontier, a fresh provider
  per request.
- **T4.6** `lookup-bench` (sequential, 16/256 in flight, batches of
  16/256; p50/p99/p999 + throughput; transport vs `server_us`; first-touch
  vs warm) and `lookup-verify` (every key vs `eth_*` at the same hash),
  both reth-free silt-cache examples fed with real keys from recent blocks.
- **T4.7** Extract `silt-node`: config, diff mapping, feed publisher,
  lookup server, `silt_multiproof` and the ExEx loop (`run_exex`) move out
  of the wrapper into a library; `rpc_module(provider)` for
  `extend_rpc_modules`; the reth pin becomes one workspace dependency;
  `silt-exex` keeps only `main` (D7). No behaviour change.

**Gates:** G4.1 wire round-trip/truncation property tests green. G4.2
server tests green with the in-memory source; `FULL=1 scripts/ci.sh`
green. G4.3 client mock-server tests green (D2 fallback on every failure
mode). G4.4 `lookup-verify` against the live datadir via `lookup-ro`:
**0 mismatches**. G4.5 latency report committed to `docs/lookup-bench.md`
(single warm lookup p50 under 1 ms end to end).

**Status (2026-11-10):** T4.1–T4.6 done; G4.1–G4.5 met against the live
datadir through `lookup-ro` (verify: 0 mismatches over ~8.3k keys, twice;
single lookups warm p50 54–79 µs / p99 <170 µs, first touch with SSD reads
p50 0.30–0.77 ms); T4.7 done (2026-11-10, same tests, now in silt-node).
The same run in the node followed on 2026-11-13, at the node's tip
(`docs/lookup-bench.md`, "In the node"): `lookup-verify` 0 mismatches over
8,021 and 8,266 keys; single lookups warm p50 118 µs / p99 0.31 ms.

### M5 — Proofs on the lookup fast path (D10)

- **T5.1** `silt_wire::lookup`: op `Proof = 4` (request items with
  hashed slots; `ProofBuilder`; validated, allocation-free `ProofRef` /
  `Nodes` / `Storages` views; `pack_path`), status `TooLarge = 5`,
  `MAX_PROOF_SLOTS`, `MAX_REQUEST_BYTES = 167 976`, `VERSION` 0 → 1.
  Tests: proof items in the 10k request round trip, 3k random proof
  answers, truncation/extension, caps, bad paths/padding/empty nodes,
  golden bytes, zero-alloc decode.
- **T5.2** Server: `StateView::proof`, `StateSource::head`, a separate
  proof pool (`proof_workers` 4, queue 64), `proof_max_depth`
  (`UnknownBlock` beyond), `TooLarge` for every op; `RethView::proof`
  over reth's v1 `multiproof` with `write_multiproof` (D10 order). Config
  `lookup_proof_workers`, `lookup_proof_max_depth`. In-memory tests:
  answers, pins, ping, depth bound, failures, `TooLarge`; a stuck proof
  never delays lookups, and the proof queue answers `Busy`.
- **T5.3** Client: `LookupClient::proof` → `ProofFrame` (zero-copy walk
  or `to_read()`), caps checked before sending, `proof_timeout` (5 s).
  Mock-server test.
- **T5.4** `proof-bench`: op 4 next to `silt_multiproof` and the bare
  walk on the live datadir, every op-4 answer compared byte for byte with
  the in-process multiproof, plus a pin-depth sweep. `lookup-verify`:
  op-4 proofs vs the node's `eth_getProof` at its head.

**Gates:** G5.1 wire tests green. G5.2 server and client tests green;
`FULL=1 scripts/ci.sh` green. G5.3 every op-4 answer byte-identical to
reth's multiproof, and every `eth_getProof` node found in op 4 (0
mismatches). G5.4 numbers in `docs/proof-bench.md`.

**Status (2026-11-13):** T5.1–T5.4 done; G5.1–G5.4 met through the
read-only harness. proof-bench: 0 of 440 answers differ, 0 root
failures. lookup-verify: 175 accounts and 120 slots at the head, every
one of 1549 account-proof and 517 storage-proof nodes present, the root
matching. Op 4 vs JSON-RPC p50: block-sized 60.2 vs 67.8 ms, 64 accounts
4.26 vs 5.46 ms, one account 225 vs 288 µs, one slot 309 vs 404 µs; op 4
adds 36–61 µs to the walk for small proofs. The depth sweep set
`proof_max_depth` to 8 (D10). The in-node run followed the same day
(`docs/proof-bench.md`, "In the node"): 0 of 440 answers differ, 0 root
failures; a block-sized proof warm p50 57.2 ms over op 4 against 89.2 ms
over JSON-RPC.

### M6 — Simulation latency vs reth's database

Simulating a transaction on silt must be no slower than simulating it on
reth's own database. The two runs use the same executor (yevm
`Executor::run`), the same mainnet transactions and the same parent state;
only the state source differs.

- **T6.1** Workload, shared by every side. For block N+1 on state N:
  - *per transaction*: each transaction alone on a fresh overlay, after
    `pre_block`;
  - *bundle*: the whole block in order.
  
  Real transactions stand in for what was pending at head N. The timer
  covers `Executor::run` and the reads it makes; fetching and decoding the
  transactions is outside it. Each sim records:
  - its result (status, gas, output hash);
  - its time;
  - reads made and, on silt, cache hits, misses and time spent in misses.
- **T6.2** **A, silt:** `Cache::from_store` holds state N, applying diff
  N+1 only after the sims, as `replay` does. Misses go to the lookup fast
  path pinned at N, with RPC as the fallback.
  - *Warm*: steady state while following the feed.
  - *Cold*: the first blocks after start.
- **T6.3** **B1, reth's database read-only, out of process:** yevm-reth's
  `RethDb` pinned at the datadir's state frontier F, simulating block F+1.
  - A runs in the same process, its store held at F (subscribed from F),
    its misses pinned at F.
  - A and B alternate transaction by transaction, swapping which goes
    first, so stalls hit both alike.
  - Under `--engine.persistence-threshold 50` F trails the head by up to
    ~35 blocks, so a read-only reader can't simulate at the head at all.
    Report that as a finding.
- **T6.4** **B2, reth's database inside the node:** an opt-in yevm-node
  task simulates each new block N+1 right after import, on
  `state_by_block_hash(N)` from the node's `BlockchainProvider` (its
  in-memory blocks over MDBX), at the head. Its notes:
  - A runs at the same moments in its own process (a silt-cache example,
    no reth), built with the node's release profile.
  - Results from the two sides are joined by (block, transaction).
  - It needs a node build with reth stopped and a binary swap; the
    reth-node operator does both.
- **T6.5** Report in `docs/sim-bench.md`, for both pairings (A/B1 and
  A/B2):
  - per-transaction and per-bundle p50 / p99 / p999 for each side;
  - paired A − B on the same transaction and state;
  - A's hit rate, and its misses per transaction with their cost;
  - cold vs warm;
  - each sim tagged by whether it overlapped a block import or a
    persistence batch.

**Placement:** `sim-bench` (A + B1) goes in yevm-reth, which already has
reth, yevm and silt-node. It adds silt-cache with `yevm`, and yevm's root
patches silt-cache's yevm dependency to the local path so both sides share
one `Chain` trait. The B2 task goes in yevm-node behind a flag. D4 is
unchanged: silt's library crates stay free of reth and yevm.

**Amended (2026-12-09, D17):** all of it lives in yevm's `yevm-node` crate:
`sim-bench` (A + B1), the standalone side A (`silt-sim`), the timing module
and the B2 task. That crate depends on silt-cache and silt-node; silt has
no yevm dependency, so nothing is patched to keep one `Chain` trait.

**Gates:**
- **G6.1** Every sim gives the same result on A and on B; a difference voids
  the latency comparison for that transaction.
- **G6.2** Warm and paired, against both B1 and B2:
  - A p50 ≤ B p50 and A p99 ≤ B p99;
  - per transaction and per bundle;
  - over at least 2,000 transactions each.
  
  Cold start is reported but not gated.
- **G6.3** The report is committed to `docs/sim-bench.md`.

**Status (2026-12-14):** both pairings are measured and reported
(`docs/sim-bench.md`, G6.3). Every outcome was the same on both sides in
both (G6.1). G6.2 is met for B1 and, for B2, per bundle only.
- **A/B1** (2026-12-10; 40 blocks, 10,805 transactions, outcomes also
  equal to the chain's receipts). Warm, per transaction p50 86 against
  123 µs and p99 3.7 against 5.0 ms; per bundle p50 45 against 70 ms, silt
  the faster side in 37 of 37.
- **A/B2** (2026-12-14; 360 blocks, 86,022 transactions). Warm, per
  bundle p50 68.4 against 72.4 ms and p99 211 against 214 ms: met. Per
  transaction p50 100 against 54 µs and p99 5.2 against 4.6 ms: **not
  met**.
  - silt is the faster side where its store has all the state a
    transaction reads: 31% of them, at 0.54 of the node's time. It is the
    slower side where it must ask the node. A round trip costs 45 to
    60 µs; the node reads its own state in 1.5 µs.
  - Pending read touches (D14) reach the store one block too late for a
    transaction's first simulation.
  - The store started empty and was still filling after 72 minutes.
- **Open:** what to do about the per-transaction gate for B2. It needs
  fewer round trips on a first simulation, or a decision that the bundle
  result is the one that counts.

## 4. Feature → milestone matrix

| # | Feature | Milestone |
|---|---|---|
| F1 | Wire types + codec + framing | M0 |
| F2 | Notification → diff mapping (fold, deletes, code, receipts, heads) | M1 |
| F3 | Spool + ack discipline (WAL safety) | M1 |
| F4 | TCP server, subscribe/catch-up, fan-out | M1 |
| F5 | Client, reconnect, chain validation | M2 |
| F6 | Store + apply path + provenance bit | M2 |
| F7 | RPC lazy fallback, whole-account, single-flight | M2 |
| F8 | Chain-shaped API (the adapter is the consumer's, D17) | M2 |
| F9 | Drop-to-cold + eviction | M2 |
| F10 | Observability (heartbeats, per-block line, break ERRORs) | M1/M2 |
| F11 | Equivalence verifier + soak | M3 |
| F12 | Path-directed multiproof RPC (`silt_multiproof`, D8) | M1 |
| F13 | Binary lookup protocol: layout, codec, limits (D9) | M4 |
| F14 | Lookup server in the ExEx (pool, pinning, backpressure) | M4 |
| F15 | Lookup client + `LookupFallback` (pipelined, D2 fallback) | M4 |
| F16 | Read-only harness, lookup bench + verifier vs live datadir | M4 |
| F17 | `silt-node` library: capabilities installable in any reth node | M4 |
| F18 | Binary proofs: op 4 layout, codec, `TooLarge`, `VERSION` 1 (D10) | M5 |
| F19 | Proof pool, depth bound, `LookupClient::proof` | M5 |
| F20 | Proof bench (byte-exact vs reth) + `eth_getProof` verify | M5 |
| F21 | Simulation latency vs reth's database (read-only and in-node) | M6 |

## 5. VERIFY before coding (facts, not assumptions)

1. Deployed reth version; the pinned tag's `install_exex` / node-builder
   API (expect churn vs. docs).
2. `ExExNotification::ChainReorged` payload: does the new chain arrive in
   the same notification (fold into Reorg+Diff) or separately?
3. `ExecutionOutcome`: receipts shape; whether new bytecode is reachable
   from the bundle (vs. needing a code lookup); destroyed-account
   representation.
4. WAL/`FinishedHeight`: exact semantics at the pinned tag (what is
   retained, what is replayed on restart).
5. yevm `main` SHA to pin for the adapter feature; `Chain` trait exact
   signatures (known today: `get/acc/code/nonce/balance/head/block`,
   async, whole-`Account` resolution). (Moot since D17: the adapter
   lives with the consumer.)
6. postcard vs bincode final call (postcard assumed: compact, no_std-clean,
   deterministic).

## 6. Risks

- **reth-as-library compile weight**: the wrapper pulls the full node —
  long builds, rustc version coupling. Contained: separate repo, CI cache,
  nobody else depends on it.
- **API churn on reth upgrades**: the wrapper is ≤200 LoC of glue by
  design (D7); gates G1.x are the re-certification suite after any bump.
- **`--dev` chains don't reorg**: the reorg path is covered by synthetic
  notification tests (G1.1/G2.1) + live observation in M3; accepted v0 risk,
  consistent with drop-to-cold being the only reorg behavior.
- **Span folding bugs**: the sharpest correctness corner (ordering,
  delete-then-recreate). Dedicated fixtures (G1.1) + the full-key live
  verifier (G3.1) both target it.
- **Consumer memory growth**: eviction (T2.5) + RSS tracked in the soak.

## 7. Out of scope (v0)

Reorgs deeper than the undo journal (D12; they drop to cold),
TLS/auth on the feed, compression, receipt storage/consumption (receipts
ride the wire; the cache exposes them as a raw stream and drops them),
multi-node fan-in, historical backfill beyond the spool.
