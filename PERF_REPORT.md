# Customer order history under concurrent writes

In a three-replica HTTP replay, indexing the order keys raised mixed throughput from **196.7 to 5,423.8 operations/s** (27.6×) and lowered **GET /orders p99 from 262.60 to 6.44 ms**. All requests and all three copies of each write were checked in both comparison arms. The process used 44.3 MiB more live Go heap (+13.6%).

## What was measured

The previous [load test](evidence/latest/17-loadtest.txt) included only 40 history calls among registration, product and checkout requests. This experiment isolates the order API and core KV path on loopback. Gateway, broker and checkout are outside its scope.

- Apple M3 Pro, 6 performance and 6 efficiency cores, 36 GB, macOS 27.0.1 (26A434), Darwin 27.0.0 arm64. Go 1.27.1, GOARM64=v8.0, CGO enabled, default compiler and GC settings, GOMAXPROCS=8. Built with `go test -c`. Race, coverage and CPU profiles ran separately.
- A single process hosts the client, one order server and three leaderless KV servers over loopback TCP. The client sends the customer header normally supplied by the gateway. Core DB uses R=2, W=2, a 2 ms read delay, 5 ms per write on every node, a 5 s RPC timeout, real JSON, retries, circuit breakers and peer fan-out. The store is in-memory. The write delays model storage latency. Logs are formatted and discarded in both timing arms.
- Each fresh process seeds 390,000 synthetic orders **per replica** for 39,000 customers, with 4–16 orders per customer and 2–5 lines per order. The deterministic trace uses Go PCG seeds 42 and 17. After 240 warmups and a separate drain, 24 closed-loop clients issue 5,400 `GET /orders?limit=50` requests plus 600 fresh `PUT /kv` calls under different customer IDs. Each worker replays every 24th operation. The write set stays separate to give every read an exact expected payload.
- Timing covers client calls, the full reply and validation. Reads compare the entire JSON body. Each write checks version 1. Cooldown checks every replica for the exact key, value, origin and version, with a 5 s convergence deadline and 250 ms settling interval. Setup, warmup, cooldown and profiling are outside the timing samples.

## Why two baselines matter

| Revision | Purpose |
|---|---|
| `c3f4a030ecfc5f904389f512011257f1c218752c` | Original source |
| `9e4b20fb08066fa9cad2d129f946c5b75b1aeba6` | Original production code with a fixed replay |
| `982f5769e40aa1996853ffdf41d629c0f2d0cc1e` | Correctness control, full map scan with cancellation handling fixed |
| `35c06361c345d7a3c4a00b119b94e7b572739ee8` | Same replay and cancellation fix, plus the indexed scan |

At read quorum the coordinator cancelled the remaining scan. A cancelled HTTP request counted as a peer failure. Repeated cancellations opened the shared circuit breaker and blocked healthy replication pushes. In the saved diagnostic, **250 of 600 timed writes** and 14 warmup writes missed a third copy. Logs counted 264 rejected pushes. W=2 succeeded. The three-copy check failed. The script records this diagnostic separately because failure counts vary with scheduling.

The fix releases the probe slot on cancellation and leaves breaker counters unchanged. Timeouts and unavailable status codes still count. Both timing arms include this fix so they perform the same replication work.

The control profile attributed **174.21 of 202.65 sampled CPU seconds (85.97%)** to `Store.Scan`, including 83.74 s under map iteration. Each read walked the whole keyspace under a read lock to return a few rows. Writers needed the same lock exclusively. An ordered B-tree now stores only keys alongside the point-lookup map. New keys and TTL sweeps update both under the same lock. Scans seek to the high end of the prefix and stop after enough live matches, reducing the key walk from O(N) to O(log N + returned rows + skipped expired rows).

## Results

| End-to-end latency (ms) | p50 | p95 | p99 | p99.9 | p99 change |
|---|---:|---:|---:|---:|---:|
| History, control | 100.87 | 204.69 | 262.60 | 352.18 | — |
| History, indexed | 2.52 | 3.67 | 6.44 | 11.33 | −97.5% |
| Write, control | 173.27 | 322.40 | 408.84 | 546.10 | — |
| Write, indexed | 10.38 | 11.26 | 16.17 | 18.33 | −96.0% |
| Mixed, control | 105.33 | 230.27 | 303.02 | 409.93 | — |
| Mixed, indexed | 2.57 | 10.39 | 10.96 | 16.17 | −96.4% |

| Per replay | Full scan | Indexed | Change |
|---|---:|---:|---:|
| Mixed operations/s | 196.66 | 5,423.84 | +2658.0% |
| History reads/s | 176.99 | 4,881.46 | +2658.0% |
| Wall time (s) | 30.51 | 1.11 | −96.4% |
| Process CPU (s) | 238.93 | 3.16 | −98.7% |
| Average cores used | 7.83 | 2.85 | −63.6% |
| Live heap (MiB) | 325.42 | 369.75 | +13.6% |
| Allocated (MiB) | 723.75 | 765.22 | +5.7% |
| GC cycles | 2.00 | 2.00 | +0.0% |
| Total GC pauses (ms) | 0.41 | 0.17 | −58.4% |

Each measurement is the median of six fresh process runs, alternating control-first and indexed-first. Each run uses nearest-rank percentiles. **p99.9** reflects about six history tail samples and the single slowest write per run. The [raw samples](docs/history-runs.jsonl) include maxima, GC counts, allocations, selected cumulative CPU profile rows and full commit IDs. Pair 0 is profiling only. The JSON latency arrays are p50, p95, p99, p99.9 and max in ms. Cumulative profile percentages overlap.

Throughput ranged from 190.4–211.9 (sample CV 3.7%) in the control to 5,328.2–5,518.7 (sample CV 1.6%) operations/s with the index. All six pairs improved throughput and history p99. For the primary throughput metric the exact two-sided paired sign test gives p = 0.03125 under independent, equiprobable signs. The six pairs share one machine.

## Trade-offs and limits

- The indexed profile spent 60.93% of 3.02 sampled CPU seconds in `syscall.rawsyscalln`. `internal/poll.(*FD).Write` accounted for 34.77% cumulatively. Short profiles have coarse sampling resolution. Process CPU includes the clients, all four servers and the transport.
- Twelve workers each issue 50 writes and 200 reads. The other twelve issue 250 reads each. At least one write-bearing worker must spend 50 × 10 ms plus 200 × 2 ms in configured delays. The resulting upper bound is **6,667 mixed operations/s** for this fixed assignment. The indexed median reaches 81.4% of that bound. This ceiling applies only to the fixed client assignment.
- Every store pays O(log N) index maintenance for new keys and swept keys. Point reads keep their map path. The live heap snapshot was taken after setup and a forced GC, before warmup. It includes the fixture and trace and does not estimate per-node RSS.
- Bounded scans previously selected an arbitrary subset before sorting. They now keep the lexicographically greatest live matching keys at both replica and quorum levels and return those keys in ascending order. The order service reverses that list to show the latest timestamp-prefixed IDs first. Timed histories all fit the limit, so both implementations must return byte-equivalent results. Over-limit regressions use the newest-first contract as the oracle. Quorum scans still lack linearizable snapshot isolation.

## Verification and reproduction

The local race suite passed 227 test events (209 top-level and 18 subtests) at 53.4% statement coverage. A full indexed HTTP replay under the race detector also passed. Ten repetitions covered the 18-cell fault matrix, a missing final acknowledgement, cancelled probes, concurrent writes and sweeps, differing quorum views and bounded histories. The differential oracle sorts the complete live key set after random updates, duplicate and stale replication, expiry and sweeps, including binary prefix boundaries. `go vet`, `go build`, module verification and golangci-lint 2.13.1 passed.

Use a full clone with the revisions above, Go 1.26.8 or newer, Python 3, Git and tar. The first command rebuilds the pinned revisions from Git archives in temporary directories, runs three profiles and executes all six pairs. A convergence failure in either comparison arm stops the run.

```bash
python3 scripts/compare-history.py > history.jsonl
python3 scripts/compare-history.py --summary history.jsonl
scripts/bench-history.sh
go test -race -count=1 -coverprofile=coverage.out -covermode=atomic ./...
go tool cover -func=coverage.out | tail -1
GOMAXPROCS=8 go test -race ./internal/order -run '^$' -bench '^BenchmarkOrderHistory$' -benchtime=1x -count=1
go test -race -count=10 ./internal/kv ./internal/order ./internal/httpx -run 'Test(FixedEighteenCellQuorumFaultMatrix|SequentialWriteRejectsOneMissingAcknowledgement|ScanDifferential|ScanBoundsAfterQuorumMerge|ConcurrentScansAndWrites|CancelledProbeIsNeutral|CancelledScansDoNotBlockReplication|BoundedHistoryKeepsNewestOrders)$'
```

For a full current profile, run `HISTORY_CPU=history.cpu scripts/bench-history.sh` and `go tool pprof -top -cum history.cpu`. Use the `HISTORY` JSON record for timings. Go's benchmark ns/op also includes setup and cooldown.

## Authenticated gateway check

A separate 60-second [Locust run](docs/gateway-locust.csv) on `b7626f4b8bdcbafe40acaffe347cc834c3c882cb` exercised the Compose stack with 1,000 products after both smoke suites passed. Twenty shoppers issued 1,168 requests, including 41 history queries and four completed checkouts. Locust recorded zero failures under the existing business-outcome rules. The session counters showed zero throttles, declines and out-of-stock events.

This single randomized integration check ran alongside CPU work on an Ubuntu host. It cannot estimate the speedup through the gateway. The six paired measurements above isolate a much larger order history with a fixed request mix.

To repeat on a fresh local stack, use Python 3.12 and Locust 2.48.0. The measured stack used a dedicated Compose project, a unique image tag and remapped host ports on loopback. The commands below use the repository's default ports.

```bash
make up && make seed && make smoke
locust -f loadtest/locustfile.py --host http://localhost:8080 --headless \
  --users 20 --spawn-rate 5 --run-time 60s --only-summary --csv gateway
```
