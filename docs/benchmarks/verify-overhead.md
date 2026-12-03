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

Workflow run 47221268399 (`bench-verify`, PR #218, GitHub-hosted `ubuntu-latest`, NATS 2.10.20 file storage,
20,000 subject records plus 2,000 interleaved, 9 rounds per variant):

| Variant | Median | Min | Max | Records/s at the median |
| --- | --- | --- | --- | --- |
| With verify on every fetch | 279 ms | 269 ms | 288 ms | 71,582 |
| Without verify (bare ordered reader) | 83 ms | 81 ms | 86 ms | 239,550 |

Overhead of the median with verify over the median without: **+234.7%** (about 3.3 times the read time). The spread
is narrow (±4% around each median), so the difference is the checks, not noise.

Where the cost goes: each fetch of at most 100 records adds four request round trips (two `StreamInfo`, one of them
with deleted details, one `next_by_subj`, one message read at the frontier). At 100 records per fetch that is about
4 round trips per 100 records on top of the fetch itself. A larger fetch batch amortises it; the checks themselves
do not depend on the batch size. Before certification this needs a decision: accept the cost, raise the fetch batch
(and measure), or reduce the reads per fetch without weakening the proof (for example skip the second
`StreamInfo` when `next_by_subj` returns a message above `A.LastSeq` and the batch was empty — any change to the
check order needs a design-doc amendment and re-review, because the order is what makes `advance` sound).
