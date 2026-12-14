# Simulation latency: silt against reth's database (PLAN M6)

The question: is simulating a transaction on silt's cache at least as fast
as simulating it on reth's own database? Two pairings were measured, and
they answer differently:

- **A/B1** (T6.3), silt against the database opened read-only by a second
  process: yes. silt is the faster side at p50 and p99, per transaction
  and per bundle.
- **A/B2** (T6.4), silt against the node's own provider at the head,
  inside the node: yes per bundle, by a little; no per transaction. A
  transaction simulated alone takes 100 µs on silt against 54 µs in the
  node at p50. silt is the faster side when its store holds all the state
  the transaction reads, and the slower side when it must ask the node for
  some of it, which it did for 69% of the transactions.

| warm | n | silt p50 | reth p50 | silt p99 | reth p99 | silt faster in | total, silt / reth |
|---|---:|---:|---:|---:|---:|---:|---:|
| A/B1, per transaction (µs) | 10,113 | 86 | 123 | 3,733 | 5,013 | 70.9% | 0.72 |
| A/B1, per bundle (ms) | 37 | 45.2 | 70.0 | 105.4 | 160.6 | 37 of 37 | 0.68 |
| A/B2, per transaction (µs) | 70,484 | 100 | 54 | 5,222 | 4,603 | 30.3% | 1.08 |
| A/B2, per bundle (ms) | 296 | 68.4 | 72.4 | 211.1 | 213.9 | 220 of 296 | 0.89 |

The two pairings ran on different machines and different blocks: compare
the two sides of one row, not one row with another. With 37 bundles, p99
is the maximum.

## A/B1: method

Measured 2026-12-10 on the Arm bench machine, next to its live mainnet
node: reth v2.11.0 with silt installed (`silt-exex`), publishing each block
when the engine executes it. The node kept importing blocks throughout.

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
- **Percentiles** are nearest-rank.

The run: 40 steps in 2.05 hours, blocks 26602084 to 26602708 (every 16th),
160 to 434 transactions per block, 10,805 transactions in all. Warm: 37
blocks, 10,113 transactions.

## A/B1: results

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

## A/B2: method

Measured 2026-12-14 on the target machine of `docs/lookup-bench.md` (16
cores, SATA SSD), in and next to its live mainnet node: `yevm-node`, which
has silt built in. It publishes each block when the engine executes it
(D15), with read touches (D13) and pending read touches (D14) on.

- **Two processes, the same code.** Both sides run `sim_tx` and
  `sim_bundle` of yevm's `yevm-node` crate: the same executor and the same
  clock as in A/B1. The node ran yevm `dfe1ad8`; side A was built from the
  same commit plus the fix in `4970500` (see Reproduce), with the node's
  profile (`maxperf`, thin LTO).
  - **A, silt**: `silt-sim`, a process at nice 10. Its silt-cache `Store`
    follows the feed at the head and starts empty. Misses go to the lookup
    fast path pinned at the parent block, with JSON-RPC as the fallback.
    The prefetch is the one of A/B1.
  - **B2, reth in the node**: the node's simulation task, a thread at
    nice 10 that `YEVM_SIM_OUT` switches on. It reads
    `state_by_block_hash(parent)` from the node's provider: the blocks
    still in memory over the database. It has nothing to prefetch.
- **Workload** (T6.1): every new block N+1 on state N, as soon as the
  block is canonical: each transaction alone, then the block as a bundle.
  silt applies diff N+1 only after its simulations of block N+1.
- **When.** A diff is on the feed 3 ms after the node has executed its
  block (p50), and the block is canonical about 0.1 s later (p50; p99
  2.3 s). Both sides start then: silt 2 ms after the node at p50 (p10
  −5 ms, p90 +7 ms). So the two simulate the same block at the same time.
  Neither is pinned to cores.
- **Join**: the two outputs are joined on block and transaction index.
  The transaction hashes agree on every pair.
- **Cold and warm**: the first 64 blocks after silt's start count as the
  cold start, the rest as warm.
- **Percentiles** are nearest-rank. With 296 warm bundles, a bundle's p99
  is the third slowest.

The run: 360 consecutive blocks in 72 minutes, blocks 26631308 to
26631667, 16 to 621 transactions per block, 86,022 transactions in all.
Warm: 296 blocks, 70,484 transactions.

## A/B2: results

### Same outcomes (G6.1)

- 86,022 of 86,022 transactions gave the same outcome on both sides.
- 360 of 360 bundles gave the same outcomes on both sides. This pairing
  does not compare them with the chain's receipts.

### Per transaction (µs)

| | n | p50 | p90 | p99 | p999 | max | mean |
|---|---:|---:|---:|---:|---:|---:|---:|
| warm, silt | 70,484 | 100 | 856 | 5,222 | 45,629 | 289,914 | 506 |
| warm, reth in the node | 70,484 | 54 | 588 | 4,603 | 46,097 | 1,184,262 | 469 |
| cold start, silt | 15,538 | 105 | 945 | 5,524 | 56,185 | 136,854 | 622 |
| cold start, reth in the node | 15,538 | 45 | 462 | 2,667 | 53,254 | 78,494 | 377 |

Paired on the same transaction and state, warm, silt minus reth: p10
−21 µs, p50 +37 µs, p90 +275 µs, p99 +1,910 µs. silt is the faster side in
30.3% of transactions, and its total time is 1.08 of reth's. In the cold
start: 16.9% and 1.65.

### By what silt had to fetch

silt makes a round trip to the node for each store miss, and one more when
the prefetch finds something to fetch: mostly a sender or a recipient that
the store does not hold. Warm, µs:

| silt fetched | pairs | share | silt faster in | silt p50 | reth p50 | silt p99 | reth p99 | total, silt / reth |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| nothing | 21,931 | 31.1% | 82.7% | 33 | 43 | 1,258 | 1,694 | 0.54 |
| a prefetch only | 15,965 | 22.7% | 2.0% | 57 | 11 | 1,468 | 1,497 | 1.56 |
| at least one miss | 32,588 | 46.2% | 8.9% | 229 | 89 | 10,813 | 9,981 | 1.17 |

By the number of misses, with or without a prefetch:

| misses | pairs | silt faster in | silt − reth, p50 | silt p50 | reth p50 | in reads p50, silt | in reads p50, reth |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 | 37,896 | 48.7% | +2 | 49 | 14 | 1.1 | 3.9 |
| 1 | 16,424 | 8.8% | +57 | 136 | 65 | 62 | 14 |
| 2 | 6,049 | 7.1% | +119 | 235 | 80 | 118 | 21 |
| 3 to 5 | 5,431 | 11.7% | +189 | 467 | 224 | 211 | 40 |
| 6 or more | 4,684 | 8.5% | +669 | 1,497 | 740 | 722 | 112 |

What a read costs:

- **The node, from its own provider**: 1.5 µs per account or slot (p50
  over transactions; p90 3.2 µs, p99 36 µs).
- **silt, from the store**: 0.3 µs (p50 over transactions without a miss;
  p90 0.8 µs). On the same transactions the node takes 1.1 µs.
- **silt, a miss**: about 60 µs (p50; p90 120 µs, p99 274 µs), measured as
  in A/B1.
- **silt, a prefetch**: about 45 µs (p50; p90 109 µs). This is silt's time
  outside reads minus the node's, on the pairs with a prefetch and no
  miss.

Outside the reads the two sides take the same time. On the pairs where
silt fetched nothing, its time outside reads minus the node's is −4 µs at
p50 (p10 −19 µs, p90 +20 µs).

### Per bundle (ms)

| | n | p50 | p90 | p99 | max | mean |
|---|---:|---:|---:|---:|---:|---:|
| warm, silt | 296 | 68.4 | 161.1 | 211.1 | 602.4 | 77.8 |
| warm, reth in the node | 296 | 72.4 | 165.7 | 213.9 | 2,455.4 | 87.6 |
| cold start, silt | 64 | 73.4 | 174.6 | 215.8 | 215.8 | 87.2 |
| cold start, reth in the node | 64 | 83.1 | 171.8 | 211.4 | 211.4 | 88.2 |

Paired, warm, silt minus reth: p10 −11.9 ms, p50 −3.2 ms, p90 +6.5 ms, p99
+26.4 ms. silt is the faster side in 220 of 296 bundles (74.3%). Its total
time is 0.89 of reth's, and 0.96 without the 15 blocks that the node
itself took over 500 ms to import (see below). Cold start: 40 of 64, total
0.99.

As in A/B1, a bundle runs after its block's per-transaction pass, so its
reads are warm on both sides: silt's store has 99.1% of them (6,653 misses
in 725,454 lookups). Time inside reads: 7.3% of silt's bundle time, 16.9%
of reth's.

### The cache

Warm, per transaction:

- Both sides make the same reads: 15.0 accounts and slots per transaction.
- Store hit rate 89.8% (1,266,059 hits, 143,639 misses). The prefetch
  brought in another 42,043 entries, for 26,247 transactions.
- 2.0 misses per transaction on average; 46.2% of transactions have at
  least one. In the cold start: 3.4 and 51.5%, hit rate 81.4%.
- Time inside reads: 28.8% of silt's simulation time, 31.6% of reth's.
- Pending read touches: the node published 11,533 over 300 of the blocks,
  38 per block.
- Per block, silt fetched 650 keys from the node (misses and prefetched
  entries) against the 2,446 that the block's bundle reads: 27%. In the
  last 104 blocks: 641 against 2,935, 22%.

The store was still filling when the run ended:

| blocks since silt's start | hit rate | misses per transaction | transactions with nothing to fetch |
|---|---:|---:|---:|
| 1 to 40 | 78.7% | 3.99 | 14.7% |
| 81 to 120 | 86.4% | 2.37 | 23.1% |
| 161 to 200 | 90.3% | 1.72 | 27.3% |
| 241 to 280 | 90.7% | 1.94 | 35.1% |
| 321 to 360 | 92.0% | 1.68 | 38.2% |

### What the node was doing

- **Block imports**: no simulation overlapped one, and the workload does
  not let one. A block's simulations start about 120 ms after the node
  imported it. All of them together take 175 ms on silt and 153 ms in the
  node (p50 per block; 0.75 s and 5.9 s at most), and the next block comes
  12 s after.
- **Persistence batches**: 23 during the run, one every 16 blocks,
  taking 1.2 to 16.4 s each. 20 of the 296 warm blocks had simulations
  during one:

  | warm | n | p50 (µs) | p99 (µs) |
  |---|---:|---:|---:|
  | silt, no batch | 65,004 | 101 | 5,166 |
  | reth, no batch | 65,004 | 54 | 4,532 |
  | silt, during a batch | 5,480 | 89 | 5,811 |
  | reth, during a batch | 5,480 | 49 | 5,051 |

  Neither median is higher during a batch. Both p99 are, by about a
  tenth.
- **Disk stalls**: the node took over 500 ms to import 15 of the warm
  blocks (p50 65 ms, 5.4 s at worst). In and around those blocks reads
  stalled on both sides. One transaction took the node 1.18 s, all of it
  in reads. silt stalls through its misses, which the same node serves: a
  transaction with two misses took 290 ms. What silt had in its store did
  not stall: the slowest bundle took 2,455 ms in the node and 602 ms on
  silt, which had 55 misses in it.

## Findings

### Against the database read-only (A/B1)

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
  read touches (D13), so these are the misses that remain with them.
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

### Against the node's own provider (A/B2)

- **Per bundle silt is the faster side; per transaction it is the slower
  one.** Per bundle: p50 68.4 against 72.4 ms, p99 211.1 against 213.9 ms.
  Per transaction: p50 100 against 54 µs, p99 5.2 against 4.6 ms. For the
  B2 pairing G6.2 is met per bundle and **not met per transaction**.
- **silt wins when its store has the state and loses when it has to
  ask.** Where it fetched nothing (31% of the transactions) silt is the
  faster side in 83% of the pairs and takes 0.54 of the node's time. Where
  it fetched anything (69%) it is the faster side in 7%.
- **One round trip costs as much as 30 to 40 of the node's reads.** 45 to
  60 µs against 1.5 µs. A read from the store saves under 1 µs against the
  node's, so one round trip takes back the gain of some 60 hits. At a hit
  rate of 99.1% (the bundles) silt is ahead; at 89.8% (transactions alone)
  it is behind.
- **The node reads its own state far faster than a second process reads
  its database.** Reads are 32% of the node's time here; they were 60% of
  the read-only side's in A/B1 (another machine). The node takes 11 µs at
  p50 for the transactions where silt only prefetched, mostly plain
  transfers. Two things help it in this workload:
  - its provider answers for recent blocks from memory;
  - it simulates a block right after importing it, so every key these
    transactions read was read by the node a moment earlier.

  The block's transactions stand in for pending ones (T6.1). What the
  node's reads cost for a transaction it has not executed yet, this run
  cannot say.
- **Pending read touches (D14) come one block too late for a first
  simulation.** What the pool worker reads on head N−1 rides in diff N.
  Here the store gets it after block N's simulations; a builder would get
  it after building block N. They help only with a transaction that stays
  pending for more than one block.
- **A fifth of what a block reads was not in the store.** After an hour
  on the feed, 22% of the keys a block reads were ones that no block had
  written or read in that hour: a sender that has not transacted lately, a
  balance that has not moved. No diff could have carried them, and each is
  a round trip.
- **The store had not finished filling.** The share of transactions with
  nothing to fetch rose from 15% in the first 40 blocks to 38% in the last
  40 and was still rising. The store keeps a key for 2,048 blocks after
  its last use, about 7 hours, so it fills for that long at most. This run
  does not show where it ends up.
- **A stall of the node's disk reaches silt only through its misses.**

## Limits

- Each pairing is one machine and one window: two hours for A/B1, 72
  minutes for A/B2.
- No simulation overlapped a block import in either pairing, so this says
  nothing about latency under one.
- A/B1 has 37 warm bundles: enough for the median and for "37 of 37", not
  for a tail.
- A/B2, the store: it started empty and was still filling at the end.
- A/B2, the processes: two of them, neither pinned, on a machine whose
  cores are of two speeds. The time outside reads is the same on both
  sides, so no skew shows in the whole; one pair can still have run on
  unlike cores.
- A/B2, the load: both sides simulate at the same moment, and silt's
  misses are served by the node that is being measured.
- A/B2, the workload: the node has just executed the block it simulates.
  That favours the node's side (see Findings).

## Reproduce

A/B1, on the node's machine, in a yevm checkout:

```sh
cargo build --locked --profile eest -p yevm-node --bin sim-bench
./target/eest/sim-bench <datadir> --feed <feed-addr> --lookup <lookup-addr> \
    --rpc <rpc-url> --steps 40 --out sim.jsonl
```

`sim.jsonl` has one line per transaction pair and one per bundle pair: the
time, the outcome and the reads of each side, and the store's hits, misses
and prefetched entries. The tables above are computed from it.

A/B2, on the node's machine. Start `yevm-node` as usual with the
simulation task on, then run side A next to it from a yevm checkout:

```sh
YEVM_SIM_OUT=<node-sim.jsonl> yevm-node node <the node's arguments>

cargo build --locked --profile maxperf -p yevm-node --bin silt-sim
nice -n 10 ./target/maxperf/silt-sim --feed <feed-addr> \
    --lookup <lookup-addr> --rpc <rpc-url> --blocks 360 --out silt-sim.jsonl
```

Each file has one line per transaction and one per bundle: the time, the
outcome and the reads, and on silt's side the store's hits, misses and
prefetched entries. They join on `block` and `i`. Restart the node without
`YEVM_SIM_OUT` afterwards: the task writes a line per simulation for as
long as it is on.

`silt-sim` needs yevm `4970500` or later. Before it, the tool asked for a
block once, when its diff arrived. With D15 that is before the block is
canonical, so nearly every block was skipped.
