# Simulation latency: silt against reth's database (PLAN M6)

The question: is simulating a transaction on silt's cache at least as fast
as simulating it on reth's own database? This page reports pairing **A/B1**
(T6.3): silt against the database opened read-only by a second process.
Pairing A/B2 (the node's own provider, T6.4) is not measured yet.

Measured 2026-12-10 on the Arm bench machine, next to its live mainnet
node: reth v2.11.0 with silt installed (`silt-exex`), publishing each block
when the engine executes it. The node kept importing blocks throughout.

## Method

- **Tool**: `sim-bench` from the `yevm-node` crate of
  [yevm](https://github.com/sergey-melnychuk/yevm) at `dfe1ad8`, built
  against silt-cache `66f6c41` (profile `eest`: release without LTO;
  `target-cpu=native`). One process, pinned to 4 cores.
- **Both sides in one process, the same executor** (yevm `Executor::run`),
  the same transactions and the same parent state. Only the state source
  differs:
  - **A, silt**: a silt-cache `Store` fed from the feed and held at block
    F. Misses go to the lookup fast path pinned at F, with JSON-RPC as the
    fallback. Before a simulation, one batched lookup fetches what the
    transactions name: senders, recipients, the coinbase, access lists.
  - **B1, reth read-only**: the node's datadir opened read-only, reading
    at its state frontier F.
- **Workload** (T6.1), each time the frontier moves, for block F+1 on
  state F:
  - *per transaction*: every transaction alone on a fresh overlay. A and
    B alternate, and which side goes first swaps from one transaction to
    the next.
  - *bundle*: then the whole block in order, once on each side.
- **The clock** covers the prefetch, `Executor::run` and the reads it
  makes. Reading and decoding the transactions is outside it.
- **Checks**: both sides must give the same outcome (status, gas, return
  data hash, log count). Each side's bundle outcomes are also compared
  with the block's receipts.
- **Cold and warm**: the store starts with the 64 diffs before the
  frontier. The first 3 steps count as the cold start, the rest as warm.
- **Percentiles** are nearest-rank. With 37 warm bundles, a bundle's p99
  is its maximum.

The run: 40 steps in 2.05 hours, blocks 26602084 to 26602708 (every 16th),
160 to 434 transactions per block, 10,805 transactions in all. Warm: 37
blocks, 10,113 transactions.

## Results

### Same outcomes (G6.1)

- 10,805 of 10,805 transactions gave the same outcome on both sides.
- 40 of 40 bundles gave the same outcomes, and both sides agree with the
  chain's receipts on every transaction.

### Per transaction (µs)

| | n | p50 | p90 | p99 | p999 | max | mean |
|---|---:|---:|---:|---:|---:|---:|---:|
| warm, silt | 10,113 | 86 | 694 | 3,733 | 14,665 | 43,591 | 324 |
| warm, reth read-only | 10,113 | 123 | 1,024 | 5,013 | 16,695 | 56,992 | 451 |
| cold start, silt | 692 | 133 | 1,131 | 5,025 | 20,919 | 20,919 | 475 |
| cold start, reth read-only | 692 | 160 | 1,446 | 7,042 | 14,427 | 14,427 | 614 |

Paired on the same transaction and state, warm, silt minus reth: p10
−384 µs, p50 −35 µs, p90 +45 µs, p99 +485 µs. silt is the faster side in
70.9% of transactions, and its total time is 0.72 of reth's.

By which side ran first (warm):

| | n | p50 | p90 | p99 | p999 | total, silt / reth |
|---|---:|---:|---:|---:|---:|---:|
| silt first: silt | 5,057 | 84 | 740 | 4,277 | 10,570 | 0.78 |
| silt first: reth | 5,057 | 120 | 1,001 | 4,982 | 13,669 | |
| reth first: silt | 5,056 | 90 | 647 | 3,220 | 15,470 | 0.67 |
| reth first: reth | 5,056 | 126 | 1,042 | 5,339 | 18,741 | |

### Per bundle (ms)

| | n | p50 | p90 | max | mean |
|---|---:|---:|---:|---:|---:|
| warm, silt | 37 | 45.2 | 73.0 | 105.4 | 49.5 |
| warm, reth read-only | 37 | 70.0 | 103.7 | 160.6 | 73.4 |

Paired, warm, silt minus reth: p10 −34.2 ms, p50 −23.0 ms, p90 −14.6 ms.
silt is the faster side in 37 of 37 bundles, and its total time is 0.68 of
reth's. The three cold-start bundles: 37.2, 54.5 and 40.6 ms on silt
against 64.3, 68.6 and 60.7 ms on reth.

A bundle runs after its block's per-transaction pass, so on both sides its
reads are already warm: silt's store has 99.2% of them (841 misses in
106,117 lookups), and reth's pages are in the page cache.

### The cache

Warm, per transaction:

- Both sides make the same reads: 14.9 accounts and slots per transaction.
- Store hit rate 89.9% (180,693 hits, 20,414 misses). The prefetch
  brought in another 5,437 entries.
- 2.0 misses per transaction on average; 43.4% of transactions have at
  least one. In the cold start: 2.7 and 57.1%, hit rate 87.4%.
- Time inside reads: 38.9% of silt's simulation time, 60.2% of reth's.
- A miss costs about 57 µs (p50; p90 105 µs, p99 339 µs). This is all
  read time of a transaction with misses divided by its misses, so it is
  an upper bound.

| warm, µs | n | p50 | p90 | p99 | p999 | max | mean |
|---|---:|---:|---:|---:|---:|---:|---:|
| no miss: silt | 5,723 | 48 | 268 | 1,652 | 9,092 | 13,377 | 131 |
| no miss: reth | 5,723 | 56 | 542 | 2,832 | 11,035 | 21,069 | 241 |
| with a miss: silt | 4,390 | 193 | 1,224 | 5,449 | 36,223 | 43,591 | 576 |
| with a miss: reth | 4,390 | 197 | 1,651 | 7,242 | 23,159 | 56,992 | 725 |

### What the node was doing

- **Block imports**: none of the simulations overlapped one. The node's
  log has 629 imports in the window (p50 18 ms from payload to canonical).
  A step takes 0.17 to 0.69 s; every step began at least 1.5 s after an
  import ended and ended at least 2.3 s before the next one began.
- **Persistence batches**: the node's log does not show them. A step
  starts within a second of the frontier moving, so right after a batch.
- **The read-only open** took 6.8 s at the start and 7.3 to 7.5 s twice
  more, each time the node's RocksDB store started a new log file. It is
  outside the clock.

## Findings

- **silt is the faster side at p50 and p99, per transaction and per
  bundle.** Warm per transaction: p50 86 against 123 µs, p99 3.7 against
  5.0 ms. Per bundle: p50 45 against 70 ms. That meets G6.2 for the B1
  pairing, on 10,113 transactions.
- **The gain is in the reads.** Both sides make the same reads; silt
  answers 9 in 10 from memory, and spends 39% of its time in reads against
  reth's 60%.
- **A miss removes the gain at the median and costs more in the far
  tail.** For transactions with a miss the two p50 are the same (193 and
  197 µs), and silt's p999 is the higher one (36 against 23 ms): each miss
  is a round trip to the node. In 1% of transactions silt is slower by
  0.5 ms or more.
- **A transaction simulated alone misses often.** 43% of them read state
  that the store does not have. The diffs here already carry each block's
  read touches (D13), so these are the misses that remain with them. This
  is the workload a simulator of pending transactions has. Pending read
  touches (D14) are meant for it; this run did not look at them.
- **A read-only reader cannot simulate at the head at all.** Its frontier
  moved 16 blocks at a time and was 35 blocks behind the feed's tip at
  every step, about seven minutes of chain. silt was held back to that
  block for the comparison; a consumer reads at the head.
- **The read-only view can also be stale.** In an earlier five-day run on
  the same node (2026-12-05 to 12-09, 2,126 steps), the only two steps
  where the sides differed were ones where the read-only database
  returned state about 30 blocks old after a RocksDB flush; silt's values
  were the chain's. `sim-bench` now reopens the datadir when that can
  happen. That run kept only its step lines: in its last 147 steps
  (45,411 transactions, no difference) a bundle took 42.0 ms on silt
  against 65.7 ms on reth on average.

## Limits

- One machine and one two-hour window.
- No simulation overlapped a block import, so this says nothing about
  latency under one.
- 37 warm bundles: enough for the median and for "37 of 37", not for a
  tail.
- A/B2 is not measured: the same transactions on the node's own provider
  at the head, against silt at the head (`YEVM_SIM_OUT` on `yevm-node`
  with `silt-sim`). That is the pairing a builder inside the node would
  see, and G6.2 asks for it as well.

## Reproduce

On the node's machine, in a yevm checkout:

```sh
cargo build --locked --profile eest -p yevm-node --bin sim-bench
./target/eest/sim-bench <datadir> --feed <feed-addr> --lookup <lookup-addr> \
    --rpc <rpc-url> --steps 40 --out sim.jsonl
```

`sim.jsonl` has one line per transaction pair and one per bundle pair: the
time, the outcome and the reads of each side, and the store's hits, misses
and prefetched entries. The tables above are computed from it.
