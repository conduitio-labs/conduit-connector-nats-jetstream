# NATS JetStream source runbook

Each entry: symptom → diagnosis → remediation. Every failure below stops the source with a stable code; the
pipeline is degraded with that code in its status. None of the remediations deletes a stream, a consumer or
messages.

## `nats.position.unverifiable`

**Symptom.** The pipeline does not start, or stops while running, with `nats.position.unverifiable` and an
`acceptFrontier` token in the message.

**Diagnosis.** The message at the source's verified frontier is gone and nothing in the stream proves it is the
history the source read. Usual cause: the configured subject was quiet for longer than the stream's `MaxAge` while
the pipeline was stopped, and other subjects kept publishing. Unusual cause: the stream was restored from a
snapshot.

**Remediation.**
1. Find out whether the stream was restored, recreated or purged while the pipeline was stopped (stream
   advisories, operator logs, `nats stream info` creation time).
2. If not, set `acceptFrontier` to the printed token exactly and restart. It waives exactly the listed missing
   sequences on the same stream and nothing else.
3. If the stream was restored, follow "Restore of a stream a pipeline reads" below.
4. Remove `acceptFrontier` once the pipeline has read past it.
5. To avoid this on every restart, give the stream a `MaxAge` longer than the subject's longest quiet period plus
   the longest downtime.

## `nats.stream.truncated`

**Symptom.** The source stops with `nats.stream.truncated`, naming missing sequences, with a token.

**Diagnosis.** Sequences above the verified frontier were removed before the source read them: age-out of a slow or
stopped pipeline, a purge, or a message delete. The source cannot see which subject a removed message had, so an
operator's delete of another subject's message also shows here.

**Remediation.**
1. Determine what was removed: `nats stream info` (first sequence, deleted count), operator actions, the stream's
   limits versus the pipeline's lag.
2. If records of the subject were lost, recover them from their source if you can.
3. To continue, set `acceptFrontier` to the printed token and restart. If the state changed meanwhile, the source
   stops with `nats.accept_frontier.mismatch` and a new token; review again.
4. If age-out caused it, raise the stream's limits or the pipeline's throughput.

## `nats.stream.recreated`

**Symptom.** The source stops with `nats.stream.recreated`. No token is offered.

**Diagnosis.** The stream is not the history the source read: it was deleted and created again, or restored from a
snapshot older than what the source read and new messages reused sequences.

**Remediation.** Determine which records were lost (messages published between the snapshot and the restore, or
before the recreate), recover them if possible, then reset the pipeline position. A token cannot accept this.

## `nats.stream.admin_event`

**Symptom.** A running source stops with `nats.stream.admin_event` naming a stream advisory.

**Diagnosis.** The stream was deleted, created or restored while the source was reading. This is best-effort
detection (advisories are delivered at most once); a missing advisory does not mean nothing happened.

**Remediation.** Check what happened to the stream, then restart the pipeline. The next start runs the full
verification and stops with one of the codes above if continuing is not provably safe.

## `nats.stream.state_inconsistent`

**Symptom.** The source stops with `nats.stream.state_inconsistent`.

**Diagnosis.** The server reports a state in which a removal is not visible. Known cause: memory storage on NATS 2.9
hides deleted tail messages.

**Remediation.** Use file storage, or a NATS server 2.10 or newer.

## `nats.stream.mirror_unsupported`

**Symptom.** The source does not start and reports `nats.stream.mirror_unsupported`.

**Diagnosis.** The configured `stream` has `mirror` or `sources` set. When the origin is deleted and created
again, the copy keeps the origin's old sequences and silently drops new origin messages that reuse them; the copy's
own state shows no gap, so the source cannot detect it.

**Remediation.** Point `stream` at the stream the messages are published to (limits retention). Do not work around
the refusal by reading the copy.

## Restore of a stream a pipeline reads

**Risk (accepted by DeVaris, 2026-12-03).** A restore to a snapshot that contains everything the source verified
but lacks messages of the subject the source had not read yet destroys those messages for every reader, and the
source cannot detect it, whether the pipeline is stopped or running.

**Procedure.**
1. Stop the pipeline.
2. Record the pipeline's position (its `stream_seq` and `frontier_seq`) and the stream's last sequence.
3. Restore. Messages above the snapshot's last sequence were destroyed by the restore.
4. If those messages mattered, re-publish them from their source, or reset the pipeline position.
5. Start the pipeline; if it stops, follow the entry for its code.

## Rollback to connector v0.3.x

**Symptom.** After a rollback, the pipeline does not start: `parse position` (`cannot unmarshal string into Go
struct field position.opt_seq`).

**Diagnosis.** Positions written by this version carry `"opt_seq":"v2"` so that v0.3.x refuses them instead of
starting from `deliverPolicy` and skipping records.

**Remediation.** Reset the pipeline position and choose where v0.3.x starts.
