# Verify overhead benchmark

What it measures: the cost of `verify` on every fetch (two `StreamInfo`, one with deleted details, one leader
`next_by_subj` read and one read of the message at the verified frontier) against reading the same stream with the
bare ordered reader and no checks. The baseline builds the same records as the source (position, metadata,
record), so the difference is `verify` alone. In-process, against a real NATS server, no Conduit engine.

- Test: `TestBench_VerifyOverhead` in `internal/source/bench_integration_test.go` (runs with `NATS_BENCH=1`).
- Configuration (committed in `benchConfig`): 20,000 messages of the subject plus 2,000 interleaved messages of
  another subject on one file-storage stream, NATS 2.10.20 (`test/docker-compose.yml`), fetch batch 1000 (the
  `fetchBatchSize` default; `NATS_BENCH_BATCH` overrides it, and the workflow also runs 100), fetch wait 1 s, 9 rounds per variant, alternating the two variants each round to spread drift evenly.
- Reported: per variant the median, minimum and maximum read time and the records/s at the median, and the
  overhead of the median with verify over the median without.
- Where it runs: `.github/workflows/bench-verify.yml` on pull requests that touch `internal/source/` and on demand;
  the numbers are in the job summary. Results recorded on a shared, heavily loaded developer machine are not
  reported here: they measure the machine, not the source.

## Results

Workflow run 47227442182 (`bench-verify`, PR #218 at 56fac02a, GitHub-hosted `ubuntu-latest`, NATS 2.10.20 file
storage, 20,000 subject records plus 2,000 interleaved, 9 rounds per variant, the baseline building the same
records as the source):

| Fetch batch | Variant | Median | Min | Max | Records/s at the median |
| --- | --- | --- | --- | --- | --- |
| 1000 (default) | With verify on every fetch | 89 ms | 83 ms | 99 ms | 224,793 |
| 1000 (default) | Without verify (reader plus record construction) | 69 ms | 66 ms | 72 ms | 289,194 |
| 100 | With verify on every fetch | 272 ms | 264 ms | 279 ms | 73,538 |
| 100 | Without verify (reader plus record construction) | 124 ms | 121 ms | 131 ms | 161,340 |

Overhead of the median with verify over the median without: **+28.6%** at batch 1000, **+119.4%** at batch 100.

Where the cost goes: each fetch adds four request round trips (two `StreamInfo`, one of them with deleted details,
one `next_by_subj`, one message read at the frontier), whatever the batch size. The cost per record therefore falls
with the batch, and it grows with the network round-trip time: the runner talks to the server over loopback, so
on a real network the fixed cost per fetch is larger. The checks do not depend on the batch size. Reducing the
reads per fetch would need a design-doc amendment and re-review, because the read order is what makes `advance`
sound.

The earlier run (47221268399, batch 100, baseline without record construction) reported +234.7%; it overstated the
overhead because its baseline skipped the position marshal and record construction the source also does. The PR
review measured the same trend on Docker for Mac across batch sizes 100 to 2000 (65.6k to 320k records/s with
verify).
