# Verify overhead benchmark

What it measures: the cost of `verify` on every fetch (two `StreamInfo`, one with deleted details, one leader
`next_by_subj` read and one read of the message at the verified frontier) against reading the same stream with the
bare ordered reader and no checks. In-process, against a real NATS server, no Conduit engine.

- Test: `TestBench_VerifyOverhead` in `internal/source/bench_integration_test.go` (runs with `NATS_BENCH=1`).
- Configuration (committed in `benchConfig`): 20,000 messages of the subject plus 2,000 interleaved messages of
  another subject on one file-storage stream, NATS 2.10.20 (`test/docker-compose.yml`), fetch batch 100, fetch wait
  1 s, 9 rounds per variant, alternating the two variants each round to spread drift evenly.
- Reported: per variant the median, minimum and maximum read time and the records/s at the median, and the
  overhead of the median with verify over the median without.
- Where it runs: `.github/workflows/bench-verify.yml` on pull requests that touch `internal/source/` and on demand;
  the numbers are in the job summary. Results recorded on a shared, heavily loaded developer machine are not
  reported here: they measure the machine, not the source.

## Results

Recorded from the workflow run on the PR that introduced the benchmark (GitHub-hosted `ubuntu-latest`). See the PR
for the run link.
