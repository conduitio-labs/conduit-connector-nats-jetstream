# Source redesign: limits retention, Conduit's position as the only state

Status: proposed, 2026-12-03; revised after reviews @ 632d109, @ 3ed2eb3 and @ bf3452f. Decision: DeVaris, 2026-12-03
("Option A").
It supersedes the approach of the pull requests 211, 212, 213 and 216, which are closed when the implementation PR
opens. Roadmap: Conduit v0.23, "NATS JetStream source and destination (certified from labs `nats-jetstream`)", planned
in [Conduit #3503](https://github.com/ConduitIO/conduit/pull/3503).

## Summary

The source reads a JetStream stream through an **ordered consumer**: ephemeral, `AckNone`, created on every Open
at `stored stream sequence + 1`, gone when the source stops. Conduit's position (a stream sequence plus the
stream's identity) is the only state. The source keeps no durable consumer and never reads a consumer's delivery
or ack state. It supports **limits retention only**: interest and work-queue streams are refused at Open with
`nats.stream.retention_unsupported`, because on them messages are removed by consumer acks and interest, and the
source cannot keep the messages after its position without a durable consumer whose state then competes with
Conduit's. One verification function runs at Open and on every fetch (empty fetches included), before any record of a
fetch is returned: it proves that the stream is the one the position was read from and that nothing of the subject
between consecutive delivered sequences was removed. A change the source cannot prove harmless stops it with a coded
error.

## Context

The v0.3.x source stored the **consumer** sequence and resumed with it as a **stream** sequence, which skips
records after a redelivery (found in the review of #211). Four rounds of fixes followed (#212, #213, #216). Each
round fixed what it targeted and each review found new loss or misfire paths, most of them caused by keeping a
durable consumer, which interest retention needs:

| Round | Found |
| --- | --- |
| #212 @ 99c5b82 | `replay` of a v0.3.x position claimed "no record skipped" on a stream whose retention had already removed messages |
| #213 @ e0cc3aa, e68d553 | restore from backup reuses sequences with an unchanged creation time; a missing message at the position left only sequence bounds; one guard had no test |
| #216 @ 71b3c47 | resuming from the kept consumer reordered records after kill -9 (`5 6 3 4`) and let Conduit checkpoint past unprocessed records; any consumer with matching subject and ack policy was trusted |
| #216 @ d8b5aa9 | ownership by name prefix refused legitimate pipelines; NATS 2.9 dropped consumer metadata so every restart refused the source's own consumer; the refusal's fix text told operators to delete a consumer, which on an interest stream discards messages; ack-ahead evidence was lost after one restart |

The common cause is two sources of truth: Conduit's position and the durable consumer's state. Every reconciliation
rule between them had an edge that lost or misordered records. On a limits stream, messages stay until the
stream's own limits remove them, regardless of consumers, so no consumer state is needed and the position can be
the only truth.

## Decision

### Supported streams and servers

- **Retention**: `limits` only, checked at Open and on every fetch (`nats.stream.retention_unsupported`, naming the
  stream and its policy). The fix text never suggests an action that consumes or discards messages:
  - `interest`: "create a limits-retention stream that mirrors this one and read the mirror; the mirror holds only
    messages published after it was created". A mirror adds a consumer to an interest stream, which keeps messages
    for it and removes none for other consumers (review probe: `I` → `IM` got all 3 messages).
  - `workqueue`: no mirror or source advice. A mirror's consumer takes every message out of a work queue (review
    probe on 2.9.25 and 2.10.20: `W` went to `msgs=0`, its mirror `WM` held all 3), so the application that owns
    the queue would lose them. The text says a work-queue stream cannot be read without consuming its messages,
    and points to the README.
  - Changed while running (NATS 2.10 allows limits → interest via `UpdateStream`; 2.9 refuses it): the same code,
    and the message says that records published or removed since the previous batch may be missing, because an
    interest stream can remove messages between two checks.
- **Per-subject limits**: a stream with `max_msgs_per_subject` and the default `discard old` is refused
  (`nats.stream.per_subject_limits_unsupported`). Such a stream removes older unread messages of the subject when
  newer ones arrive, which a slow reader experiences as silent loss. It also removes other subjects' messages from
  the middle of the stream all the time, and the source cannot tell those deletions apart from its own subject's.
  The fix text says that the stream keeps only the latest values per subject, and that a pipeline that must see
  every message needs a stream without per-subject limits. It does not suggest mirroring. `discard new` with
  per-subject limits removes nothing (the publisher is refused) and is supported.
- **Server**: NATS **2.9.0 or newer**. Nothing in this design needs 2.10. It uses no consumer metadata. A single
  filter subject is enough (multiple `FilterSubjects` need 2.10). The ordered consumer, `GetMsg` and stream info
  with deleted details all work on 2.9.25 (verified below and in the review). The ordered consumer is created
  through the `CONSUMER.CREATE` API with a filter subject, which arrived in 2.9.0, so older servers are refused at
  Open with `nats.server_unsupported` (minimum version in the message). Tests run against 2.9.25 and 2.10.20, and
  the refusal test against 2.8.4.

### Position (single source of truth)

```json
{"opt_seq":"v2","v":2,"subject":"orders.created","stream_seq":42,
 "stream_created":"2026-12-03T10:00:00.123456789Z","msg_time":"2026-12-03T11:00:00.000000001Z",
 "frontier_seq":97,"frontier_time":"2026-12-03T11:00:02.000000005Z"}
```

- `opt_seq: "v2"` is a rollback guard, not data. v0.3.2 decodes positions with `json.Unmarshal` into
  `struct{ OptSeq uint64 "json:\"opt_seq\"" }` (`internal/source/position.go` at v0.3.2, `parsePosition`, lines
  41–53). It ignores unknown fields, so a position without this field decodes as `opt_seq 0`. `getSubscriberOpts`
  (`internal/source/iterator.go` at v0.3.2, lines 64–86) then starts from `deliverPolicy`, which with `new` skips
  everything published during the rollback. With a string in `opt_seq`, the decode fails (`json: cannot unmarshal
  string into Go struct field position.opt_seq of type uint64`, verified with v0.3.2's type) and Open fails with
  `parse position`. So rollback fails closed. v0.3.0 and v0.3.1 use the same type
  (`source/jetstream/position.go:27`), so rollback to them fails closed too. Test: `TestPosition_V032RejectsV2`
  decodes every position the new code writes with v0.3.2's type and expects that error.
- `v`: the format version.
- `subject`: the configured subject the record was read with.
- `stream_seq`, `msg_time`: the stream sequence and server time of the record's message. Resume starts at
  `stream_seq + 1`.
- `stream_created`: the stream's creation time (UTC), the stream's identity.
- `frontier_seq`, `frontier_time`: the **verified frontier** `F` (below), as it stood when the record was returned.

All times are stored at full nanosecond precision and compared with `time.Time.Equal`. Recreates measured about
15 ms apart had distinct `Created` values. Unknown versions fail with `nats.position.version`, and unparseable
positions fail with `nats.position.invalid`. The parser reads `opt_seq` as a number (v0.3.x) or as `"v2"`.

### The verified frontier

All proofs use one state, the **verified frontier** `F = (seq, time)`. It replaces the earlier draft's separate
anchor, position-time check, continuity alternatives and jump frontier. Two invariants hold for it:

1. **Identity.** The stream message at `F.seq` was stored at `F.time`, and the stream was created at
   `stream_created`. A stream whose message at `F.seq` still has that time and creation time has the same history up
   to `F.seq`. The exception is a restore to a snapshot taken after `F` (see Known undetectable case).
2. **Coverage.** Every message of the subject with a sequence ≤ `F.seq` was delivered by the source. It may have
   been delivered and then removed, but it was never removed unseen.

`F` lives in memory while running and in every record's position. It changes in exactly one place: `advance`, at the
end of a successful `verify`. The position of each returned record carries `F` as it stood for that record. For a
record that is not the last of its fetch, that is `F = (record.seq, record.msg_time)`. Coverage holds trivially
there, because later subject messages in the same fetch exist. For the last record it is the advanced `F`.

### Open

1. Connect and check the server version (`nats.server_unsupported`).
2. `StreamInfo` (with deleted details) for the configured `stream`. These must all hold, or Open fails closed:
   - the stream exists (`nats.stream.not_found`);
   - limits retention (`nats.stream.retention_unsupported`);
   - no per-subject limit that discards old messages (`nats.stream.per_subject_limits_unsupported`, see Supported
     streams);
   - a subject filter that covers the configured `subject` (`nats.stream.subject_not_bound`).
3. With a v2 position, its `subject` must equal the configured `subject` (`nats.position.subject_mismatch`).
4. `verify` with `F` and `last` taken from the stored position. A new pipeline has no position: `F` is set from the
   stream's state when the consumer starts (`LastSeq`/`LastTime` for `deliverPolicy: new`; nothing to prove for
   `all`).
5. Create an ordered consumer: `FilterSubjects: [subject]`, `ByStartSequence` at `stream_seq + 1`, or
   `deliverPolicy` without a position.

### `verify` and `advance` (Open, every fetch, empty fetches included)

`verify` runs at Open and on every fetch, before any record of the fetch is returned. A fetch that returns nothing
still runs it, so a change to an idle stream is seen within one fetch wait. Its inputs are:

- `F`;
- `last`, the last record returned (the stored position until then);
- the fetch's records `r1..rk` (possibly none);
- one `StreamInfo` with deleted details;
- one `GetMsg(F.seq)`;
- one `GetLastMsgForSubject(subject)`.

Every failure is closed. The checks, in order:

| # | Check | Error |
| --- | --- | --- |
| 1 | `Created == stream_created`; retention, per-subject limits and subject binding as at Open | `nats.stream.recreated`; the Open codes |
| 2 | Identity: the message at `F.seq` exists with time `F.time`, **or** the stream aged out empty exactly at `F` (`LastSeq == F.seq` and `LastTime == F.time`) | the message exists with another time, or `LastSeq < F.seq`: `nats.stream.recreated`. It is gone and the stream has moved on: `nats.position.unverifiable` |
| 3 | Coverage: in `(F.seq, r1.seq)` and between consecutive records, no sequence was removed that the source did not deliver. A removal is `FirstSeq` passing into the range, or a deleted sequence in it | `nats.stream.truncated` |

Then `advance`. Let `g = GetLastMsgForSubject(subject)`, the newest message of the subject now in the stream:

- If there is no `g`, or `g.seq ≤ rk.seq` (`last.stream_seq` for an empty fetch), the stream holds no undelivered
  message of the subject. Check 3 also ran over `(F.seq, LastSeq]` minus delivered sequences. So set
  `F = (LastSeq, LastTime)`.
- Otherwise, if the fetch returned records, set `F = (rk.seq, rk.msg_time)`. Otherwise `F` is unchanged.

Why this is sound and why the earlier problems go away:

- **Truncation means one thing.** "A message of the subject that the source needed and never delivered was removed."
  Check 3 looks only at `(F.seq, …)`. Coverage guarantees that nothing at or below `F.seq` is missing. A sequence
  removed above `F` that the source did not deliver could be the subject's, and the source cannot see a removed
  message's subject, so it stops.
- **Quiet subjects no longer trip truncation while running** (review @ bf3452f, item 3). When the subject has
  nothing undelivered, `F` advances to the stream's `LastSeq` on every fetch, including empty ones. Other subjects'
  messages that age out later sit below `F` and are never examined. The review's probe was a multi-subject
  `MaxAge` 2s stream, `Q.a` quiet for 4 s while `Q.b` published, then `Q.a@42`. The jump `1 → 42` is checked only
  above the frontier, which is at most one fetch interval old, so the probe passes. A subject message published
  and removed between two fetches still shows: by age, as `FirstSeq` passing `F.seq + 1`, which can only happen
  when `MaxAge` is shorter than the fetch interval and deserves to stop; by delete, as a deleted sequence above
  `F`. Test: `TestRead_QuietSubject_NoFalseTruncation`, with a guard on `advance`.
- **Identity while running.** `F` is at most one fetch interval old, so its message is still there unless
  `MaxAge` is shorter than the fetch interval. The aged-out-empty equality covers a fully idle stream.
- **Restore while caught up and idle** (review @ 3ed2eb3, confirmed fixed). The empty fetches' `verify` sees
  either `LastSeq < F.seq` or a different message at `F.seq`, and stops before any record of the new history.
  Tests: `TestRead_StreamRestoredWhileIdle`, `TestRead_StreamRestoredWhileIdle_FastPublish`.
- **Recreate or restore while running.** `Created` (check 1) or the message at `F` (check 2). Tests:
  `TestRead_StreamRecreatedWhileRunning`, `TestRead_StreamRestoredWhileRunning`.
- **No reset detection needed.** `verify` runs on every fetch whether or not the ordered consumer reset.
- **No `LastTime` regression check.** Message timestamps come from the leader's clock, so an R3 leader change with
  clock skew can give a newer message an earlier time. Restores are already caught by `LastSeq < F.seq` and by the
  message time at `F.seq`, so `LastTime` is compared only for equality, in the aged-out-empty case. This is
  exercised in `TestRead_LeaderStepdown`.
- **Ack-ahead cannot occur.** On a limits stream an ack removes nothing, and `F` and the resume point come only
  from Conduit's stored position.
- **Empty streams** report `deleted=[0]` on both servers. That is harmless to check 3, and the property-test
  generator includes it.
- **Premise to verify** (not yet probed): `GetLastMsgForSubject` with the configured filter, including wildcard
  filters, on 2.9.25 and 2.10.20. If a server does not support the filter form, `advance` only moves `F` to
  delivered records. That is still sound, but quiet subjects would then trip truncation, so such a filter is
  refused at Open rather than run in that mode. Test: `TestOpen_LastMsgForSubject_FilterForms`.

### Restart after a quiet period, and the one-shot acceptance

At Open, `F` is the frontier stored with the last record, and nothing advanced it while the pipeline was stopped.
If the subject was quiet longer than `MaxAge` while other subjects kept publishing, the message at `F.seq` has aged
out: check 2 gives `nats.position.unverifiable`. Check 3 may also find removals above `F` that belonged to other
subjects. While stopped, neither can be proven: a restore keeps `Created`, and the source saw nothing. So the source
fails closed. The error names:

- the stored `F`;
- `FirstSeq`;
- the stream's `MaxAge`;
- the stream's current `LastSeq@LastTime` as a token.

The operator accepts with `acceptFrontier: "<LastSeq>@<LastTime>"`, copied from the error. This is the only
acceptance setting; `allowStreamGap` and `allowUnverifiedPosition` are gone. It is an operator-supplied `F`:

- At Open, if the stored position fails check 2 or 3, the source applies the token only when the stream's message
  at the token's sequence exists with the token's time (or the stream aged out empty exactly there). It then sets
  `F` to the token, logs the acceptance and the waived range `(stored F.seq, token seq]` at error level, and
  continues. Messages of the subject that still exist after the stored position are delivered. Only removals at or
  below the token are waived. Anything above it is still checked.
- **Re-application is harmless, so it needs no durable consumption.** Restarts before the next stored record apply
  the same token. Re-applying it requires the message at the token's sequence to be unchanged, which proves that
  nothing up to the token was restored or recreated since the acceptance. If it was, check 2 fails against the
  token's message with `recreated`. Gaps above the token are still checked, so re-application accepts nothing the
  operator was not shown. The review's sequence is now caught:
  1. the token is accepted;
  2. `M@100` is delivered and not acked;
  3. the process crashes;
  4. the stream is restored from a snapshot taken before 100, and sequence 100 is reused;
  5. at restart 2 the token's message (sequence ≥ 100) is rewritten or regressed, so the source fails with
     `nats.stream.recreated`.

  If the token's message has aged out instead, the source reports a new error with a new token.
- After the next stored record, positions carry a frontier at or beyond the token, so the stored position no
  longer fails and the token is not consulted. The README tells the operator to remove it.
- Test: `TestOpen_AcceptFrontier`. It covers:
  - a wrong token is refused;
  - the right token is accepted, and only removals at or below it are waived;
  - the review's restart-2 sequence fails with `recreated`;
  - a stale token whose message aged out produces a new error.

Coordinator item 3 asks for the token to be consumed durably before anything is delivered. That needs state outside
Conduit's position, which would be a second source of truth. Binding the token to the stream's own state gives the
property that durable consumption was meant to give, namely that a token never accepts a later, different event.
It does so with no extra state. If review prefers real durable consumption, the option is a NATS KV entry per
pipeline written before the first delivery, and the doc would then have to justify that second store.

### Known undetectable case: restore to a snapshot taken after `F`, while stopped

What is lost, precisely:

- The pipeline stops at frontier `F`. Messages of the subject are published after `F`: `a_unread@11`.
- The operator restores the stream from a snapshot taken after `F` but before those messages, then publishing
  continues and reuses the sequences.
- The restored stream is a consistent continuation of everything the source verified: it has the same `Created`,
  the message at `F` is unchanged and nothing above `F` is missing from it.
- The destroyed messages were never seen by the source. Open passes and delivers the new history. `a_unread@11` is
  lost without an error.

Review probe on both servers:

- `a1..a5` with position and `F` at 5, then `b6..b10`, then a backup;
- `a_unread@11` and `b12`;
- `rm` and restore (`last=10`), then `b'11 b'12`;
- Open passes, and nothing is delivered after it.

While running this is detected, because `F` advances past 11 before the restore and the restore then regresses or
rewrites `F`'s message. The operator's restore is what destroyed the messages, for every reader. What the source
fails to do is report it.

This is a known silent path. It stays in the suite as an expected failure that asserts the silent loss:
`TestOpen_RestoreAfterFrontier_ExpectedFailure`, in the pattern of the Postgres connector's `test/externalstate`.
It is **not** resolved by this document. It needs DeVaris's written decision on this PR, choosing among:

1. **Operator restore procedure with a coded check.** Restoring a stream that a pipeline reads requires that
   pipeline to acknowledge the restore. For example, the README procedure sets `acceptFrontier` to the restored
   stream's state, and Open refuses a stream whose snapshot-restore advisory is newer than the stored position.
   This needs a way to see that a restore happened while stopped. JetStream emits restore advisories
   (`$JS.EVENT.ADVISORY.STREAM.RESTORE_COMPLETE.<stream>`), but a stopped source cannot receive them unless
   something else records them, for example a stream that captures advisories, which would need an operator-created
   advisory stream.
2. **Wall-clock bound at Open.** Refuse when the stream's `LastTime` is older than the pipeline's stop time by more
   than a bound, or when it is in the future. This catches some restores, but not one taken minutes before the
   stop. It is a heuristic, not a proof.
3. **Stream-level fingerprint.** A server-provided checksum or restore counter. JetStream exposes none that a
   restore changes (`Created` survives), so this would need a NATS feature request.
4. **Accept as documented operator responsibility.** A restore destroys messages for all readers, and the source
   cannot see messages it never read. Under the October rules this needs DeVaris's explicit written acceptance.

### Reading while running

The source fetches batches from the ordered consumer and runs `verify` and `advance` on every fetch, empty or not,
before returning any of its records. The ordered consumer delivers in stream order, and nats.go recreates it from
the last delivered stream sequence when it detects a consumer-sequence gap or lost heartbeats. That reset is why a
running recreate or restore is dangerous, and why `verify` runs on every fetch. `TestRead_ServerRestart`,
`TestRead_HalfOpen` and `TestRead_LeaderStepdown` verify the reset behaviour.

- **Why one check after the fetch is enough.** Delivery is in stream order. A message of the subject above `F` that
  existed when the consumer passed its sequence would have been delivered. So if it was not delivered, it was
  removed before then, and every removal shows either as `FirstSeq` moving past it or as a deleted sequence. This
  was verified for:
  - per-subject limits;
  - `DeleteMsg`;
  - purge;
  - a subject-filtered purge, which shows as interior deletes, `del=[3 4 6 8 12]`, and does not move `FirstSeq`.
- **Remaining false positives fail closed and are rare.** The source cannot see a removed message's subject. So an
  explicit delete or subject-filtered purge of _another_ subject above `F` stops the source with
  `nats.stream.truncated`. Per-subject-limit streams are refused, and age-out lands below `F` (see `advance`), so in
  normal operation only an operator's destructive action triggers this. The operator then accepts it with the
  one-shot `acceptFrontier` token. No standing flag exists.
- **Cost.** Per fetch, empty fetches included: one `StreamInfo` with deleted details, one `GetMsg(F.seq)` and one
  `GetLastMsgForSubject` (about one round per fetch wait while idle). Deleted details grow with the stream's
  interior deletes. The benchi measurement before certification includes a stream with many interior deletes,
  left by a subject-filtered purge.

### Ack semantics

The consumer is `AckNone`, and `Source.Ack` does nothing toward NATS. That is correct on a limits stream: an ack
removes nothing, and nothing on the server depends on it.

- **Invariant 1** (never ack upstream before durable downstream). Nothing is acked upstream. The upstream state that
  matters is Conduit's stored position, and Conduit stores it only after the destination confirmed the record.
- **Invariant 2** (positions monotonic and crash-safe). The position is the stream sequence of a record Conduit
  acknowledged. Records are delivered in stream order, so acknowledged positions only grow. A restart resumes at
  `stream_seq + 1`. A crash anywhere before Conduit stores a position re-delivers from the previous one: duplicates,
  never a skip. A SIGKILL test proves order and no-skip.
- **Invariant 3** (at-least-once). A record is skipped only if its message disappears before it is read. That is
  detected at Open and on every fetch, and the source stops with a code unless the operator accepted that exact stream
  state with the one-shot `acceptFrontier` token.

There is nothing to nak on stop, no redelivery path, and no ack wait.

### External-state catalogue

Each case has a real-NATS test (names are the planned ones). A case that cannot be made safe stays in the suite as
an expected failure.

| Case | Behaviour | Test |
| --- | --- | --- |
| Stream deleted (pipeline stopped) | Open: `nats.stream.not_found` | `TestOpen_StreamDeleted` |
| Stream deleted while running | next batch's `StreamInfo` fails: `nats.stream.not_found` | `TestRead_StreamDeletedWhileRunning` |
| Recreated while running (consumer resets to `last + 1` on the new stream) | per-fetch `Created` check: `nats.stream.recreated` | `TestRead_StreamRecreatedWhileRunning` |
| Restored from a snapshot while running (`Created` kept) | `LastSeq < F.seq` or a different message at `F.seq`: `nats.stream.recreated` | `TestRead_StreamRestoredWhileRunning` |
| Restored while caught up and idle (the consumer resets to consumer sequence 1 before its first delivery) | empty-fetch `verify` (`LastSeq < F.seq`) or the first fetch with records (message at `F.seq` differs): `nats.stream.recreated`, before any record of the new history | `TestRead_StreamRestoredWhileIdle`, `TestRead_StreamRestoredWhileIdle_FastPublish` |
| Quiet subject on a multi-subject `MaxAge` stream, while running (resets included) | `F` advances to `LastSeq` while the subject has nothing undelivered; no `truncated`, no `unverifiable` | `TestRead_QuietSubject_NoFalseTruncation`, `TestRead_QuietSubject_ResetsAndRestarts` |
| Quiet subject longer than `MaxAge`, restart | `nats.position.unverifiable` (and possibly `truncated` above `F`); one-shot `acceptFrontier` token bound to the stream state | `TestOpen_QuietSubjectAgedOut`, `TestOpen_AcceptFrontier` |
| Recreated, same name (new creation time, sequences restart) | `nats.stream.recreated` | `TestOpen_StreamRecreated`, with the message at the position deleted too: `TestOpen_StreamRecreated_PositionMessageGone` |
| Restored from a snapshot taken before the position, new messages reuse sequences | `nats.stream.recreated` (message time) | `TestOpen_StreamRestored` (snapshot/restore through `$JS.API`) |
| Restored from an older snapshot, nothing published since | `nats.stream.recreated` (last sequence) | `TestOpen_PositionPastLastSeq` |
| Messages after the position aged out or purged while stopped | `nats.stream.truncated` | `TestOpen_Truncated_Limits`, `TestOpen_Truncated_Purge` |
| Messages before the position aged out (normal) | resumes | `TestOpen_PrefixAgedOut` |
| A message of the subject removed while running (limits, `DeleteMsg`, subject-filtered purge) | `nats.stream.truncated` before the next record is returned | `TestRead_GapWhileRunning_{MaxMsgs,DeleteMsg,PurgeSubject}` |
| Message aged out after delivery inside a contiguous batch | no error | `TestRead_ContiguousBatchAgedOut` |
| Position's message aged out, stream aged out empty (`LastSeq` and `LastTime` match) | resumes | `TestOpen_AgedOutEmpty_Continuous` |
| The record's message aged out, the message at `F.seq` present | proven by `F`; resumes | `TestOpen_PositionMessageAgedOut_FrontierPresent` |
| The message at `F.seq` aged out, newer messages present | `nats.position.unverifiable` (one-shot `acceptFrontier`) | `TestOpen_FrontierAgedOut` |
| Pipeline `subject` changed (stored position read for another subject) | `nats.position.subject_mismatch` | `TestOpen_SubjectChanged` |
| Stream's subjects edited to drop the subject, at Open and while running | `nats.stream.subject_not_bound` | `TestOpen_SubjectNotBound`, `TestRead_SubjectUnboundWhileRunning` |
| `max_msgs_per_subject` with `discard new` | the publisher is refused when the subject is full; the source is unaffected and delivers what is stored | `TestRead_DiscardNewPerSubject` |
| `max_msgs_per_subject` with `discard old` | refused at Open and on every fetch: `nats.stream.per_subject_limits_unsupported` | `TestOpen_PerSubjectLimitsRefused`, `TestRead_PerSubjectLimitsAddedWhileRunning` |
| Another subject deleted or purged above `F` by an operator | `nats.stream.truncated` (fails closed; the subject of a removed message is invisible); one-shot `acceptFrontier` | `TestRead_OtherSubjectDeleted_FailsClosed` |
| Restore to a snapshot taken after `F`, while stopped | **not detected**: unread messages published after `F` and destroyed by the restore are lost without an error (see Known undetectable case) | `TestOpen_RestoreAfterFrontier_ExpectedFailure` (expected failure, asserts the silent loss) |
| Sealed stream | reads continue | `TestRead_SealedStream` |
| Reading a mirror or sourced stream whose origin is purged or recreated | The mirror keeps what it already holds. The expected behaviour is that an origin recreate does not move the mirror's sequences backwards, and if it does, `LastSeq < last` fails closed. Not verified yet: an expected-failure test until it is | `TestRead_MirrorOriginRecreated` (expected failure until verified) |
| Ack-ahead: Conduit's position lags, two restarts | resumes both times, nothing lost (no ack state exists) | `TestOpen_PositionLags_TwoRestarts` |
| Retention changed to interest/workqueue after creation (2.10 allows it) | Open and next batch: `nats.stream.retention_unsupported`; while running, the message says records may be missing | `TestOpen_RetentionUnsupported`, `TestRead_RetentionChangedWhileRunning` |
| Permissions revoked (no access to the stream or consumer API) | Open: the server's permission error, wrapped with `nats.permission_denied`; while running: the same code from the failing fetch or `StreamInfo` | `TestOpen_PermissionDenied`, `TestRead_PermissionRevokedWhileRunning` (server with an accounts config, reloaded) |
| Connection half-open (TCP alive, no traffic) | missed heartbeats: the ordered consumer resets from the last delivered sequence; the client's ping interval closes the connection; reconnect resumes in order | `TestRead_HalfOpen` (pause the server container, `docker pause`) |
| Server restart (single node, file storage) | ordered consumer resets and resumes in order | `TestRead_ServerRestart` |
| Cluster failover (R3, leader change) | ordered consumer resets and resumes in order, no gap reported | `TestRead_LeaderStepdown` (3-node compose profile, CI on a schedule) |
| Two pipelines reading one stream | independent: each has its own ephemeral consumer and its own position | `TestRead_TwoSourcesIndependent` |
| kill -9 mid-read | restart delivers from `stored + 1`, in order, no skip | `TestSource_Kill9_ResumesInOrder` (SIGKILL of a test-binary subprocess) |

### Upgrade from v0.3.2 (the last release)

v0.3.2 positions are `{"opt_seq":N}`, where N is a **consumer** sequence:

- **Provable conversion.** If v0.3.2's consumer still exists (a kill -9 leaves it; a clean stop deletes it), the
  configured `durable` names it exactly. If its `AckFloor.Consumer == N`, then `AckFloor.Stream` is the stream
  sequence of the last acknowledged record. The source converts to `stream_seq = AckFloor.Stream` and verifies the
  stream as for a v2 position (`stream_created` and `msg_time` are taken from the message at that sequence). This
  is the only provable mapping. It needs all of:
  - the exact-named consumer;
  - a pull consumer on the configured subject with no metadata (the shape v0.3.2 created);
  - ack policy `explicit` or `all`, so the ack floor reflects acks and the proof does not reason about `AckNone`
    floors;
  - an exact match of N.
- **Otherwise**, as in #212: the `legacyPosition` setting.
  - `fail` (default): `nats.position.legacy`. The fix text says to choose `replay` or reset the position. It never
    suggests deleting anything.
  - `replay`: read from the stream's first message (duplicates). It stops with
    `nats.position.legacy_history_gone` if `FirstSeq > 1`, because the old position cannot show whether removed
    messages were read.
  - `replayRetained`: the explicit opt-in to start at the first message left.
- **v0.3.2's leftover consumer.** Proposed, pending DeVaris: it is not deleted automatically. On a limits stream,
  deleting it loses no messages, but an exact name proves only that the name was configured, not that no other
  application reads through that consumer. The source logs it once per Open: "consumer `<name>` on stream
  `<stream>` was left by connector v0.3.x; it is safe to remove if no other application uses `<name>`". It reads
  nothing from that consumer except the conversion above.
- Unreleased formats from #212–#216 never shipped and need no migration.

The README gets an "Upgrading from v0.3.x" section with these steps and the codes.

### Configuration changes

| Parameter | Change |
| --- | --- |
| `durable` | used only to find a v0.3.2 consumer for the conversion; deprecated (announce in this release, warn from the next, remove no earlier than two minors later) |
| `deliverSubject`, `ackPolicy`, `bufferSize` | consumer settings that no longer apply. `ackPolicy` other than its default is refused with `nats.config.unsupported`, because `none` or `all` silently meant different delivery before. The other two are accepted and ignored with a deprecation warning, same schedule |
| `deliverPolicy` | kept (`all`, `new`), used only without a position |
| `legacyPosition`, `acceptFrontier` | as described above. `acceptFrontier` takes the one-shot token from the error. There is no `allowStreamGap` and no `allowUnverifiedPosition` |

### Errors

Every code goes in the README table with what to do: `nats.server_unsupported`, `nats.stream.not_found`,
`nats.stream.retention_unsupported`, `nats.stream.per_subject_limits_unsupported`, `nats.stream.subject_not_bound`,
`nats.stream.recreated`,
`nats.stream.truncated`, `nats.position.unverifiable`, `nats.position.subject_mismatch`, `nats.position.legacy`,
`nats.position.legacy_history_gone`, `nats.position.version`, `nats.position.invalid`, `nats.permission_denied`,
`nats.config.unsupported`. No fix text advises an action that deletes, consumes or discards a stream, a consumer
or messages (including mirroring or sourcing a work-queue stream, see Supported streams).

### Destination

Audited (`internal/destination`), not affected. `Write` publishes each record synchronously (`js.Publish` waits for
the PubAck) in order, and returns the count written before the first failure, so the SDK acks only records the
stream stored (invariant 1). Retries cover "no responders" only, so a timed-out publish whose PubAck was lost can
produce a duplicate (at-least-once). A follow-up, not part of this change, is to set `Nats-Msg-Id` from the
record's position so the stream's duplicate window removes those. The destination is unchanged here.

## Failure modes

- **Crash anywhere.** Restart from Conduit's last stored position: duplicates since then, no skip, in order (kill
  -9 test).
- **Stream changed while stopped or while running.** `verify` at Open and on every fetch. Every outcome either
  resumes correctly or fails with a code.
- **Messages removed while running.** The coverage check above `F` fails closed. Other subjects' removals below `F`
  are never examined, so quiet subjects and age-out do not trip it. An operator's delete of another subject above
  `F` fails closed and is accepted with the one-shot token.
- **Restore to a snapshot taken after `F`, while stopped.** Not detected (Known undetectable case). Expected-failure
  test, pending DeVaris's decision.
- **Slow pipeline on a short-retention stream.** Messages age out before they are read, which is a real loss
  caused by the stream's limits. The source stops with `nats.stream.truncated`, naming the first available sequence.
  It is surfaced, not hidden.
- **Server or network trouble.** The ordered consumer resets from the last delivered sequence; nats.go reconnects.
  None of this affects the position.
- **Disk.** No durable consumers, so nothing is retained on the server on the source's behalf.

## Observability

- Open logs the stream, retention, the start sequence and why (position, `deliverPolicy`, legacy conversion).
- Each fail-closed path logs and returns its code, and the pipeline degrades with that code in its status.
- Counters, if the SDK exposes them: batches checked, gaps detected, ordered-consumer resets.

## Rollback

Rollback to v0.3.2 **fails closed**. Every v2 position carries `"opt_seq":"v2"`. v0.3.2 cannot decode it, so its
Open fails with `parse position` and does not start from `deliverPolicy` (see Position;
`TestPosition_V032RejectsV2`). To roll back, the operator resets the pipeline's position and chooses where v0.3.2
starts, which the release notes say. The redesign creates nothing durable on the server, so a rollback leaves
nothing behind.

## Alternatives considered

1. **Keep patching the durable-consumer design** (#212–#216). Rejected. Four review rounds each found new loss,
   reorder or misfire paths, all from reconciling a durable consumer's state with Conduit's position: kill -9
   reorder, trust in foreign consumers, prefix ownership, NATS 2.9 metadata, lossy fix advice, and ack-ahead
   evidence decay. Each fix added state and rules. The design had no single source of truth.
2. **Option B: support interest and work-queue streams** with a durable consumer whose state is only a retention
   anchor. Every Open repositions from Conduit's position by creating a new consumer before deleting the old one,
   with exact ownership metadata, which needs NATS 2.10. Deferred until there is demand. It is what #216 converged
   on, it carries all the reconciliation risk above, and limits streams (or a limits mirror of an interest stream)
   cover the integration use case. A later design doc can reopen it.
3. **Durable consumer on limits streams** (no interest support). Rejected. It brings back consumer state without
   any benefit: limits streams keep messages without consumers.

## Test plan

- Every catalogue case above, against real NATS 2.10.20 and 2.9.25 (compose), plus 2.8.4 for the version refusal.
- `TestSource_Kill9_ResumesInOrder`: SIGKILL a test-binary subprocess mid-read, restart at its last acked position,
  and assert the exact sequence (order and no skip).
- Upgrade tests: a v0.3.2-shaped consumer and position, with the provable conversion; each `legacyPosition` value;
  no consumer at all.
- Acceptance suite v2 against real NATS (a separate PR once this lands).
- Unit and property tests:
  - position round trip;
  - `verify`/`advance` as a pure function over generated histories. A history is a mix of subjects, deliveries,
    age-out, interior deletes (including `deleted=[0]` on empty streams), restores and recreates.
  - The properties are: no removal of an undelivered subject message is missed; no `truncated` is reported for
    removals of other subjects below `F` or for contiguous deliveries; no restore before `F` passes; and `F` only
    moves forward and only where the coverage invariant holds.
- Guard markers (`// guard: … tests=…`) on every fail-closed check, each verified by removing it.

## Premises verified against a real server

`nats:2.10.20-alpine3.20` and `nats:2.9.25-alpine3.18` (the repo's compose file), nats.go v1.48.0 `jetstream`
package, local probe program, 2026-12-03:

| Premise | 2.10.20 | 2.9.25 |
| --- | --- | --- |
| An ordered consumer with `FilterSubjects: [a]`, `ByStartSequence` 7, on a stream interleaving another subject, delivers `6@7 7@9 8@10 9@11 10@13` (payload@stream seq) | yes | yes |
| The ordered consumer is `AckNone`, not durable, memory storage, 5 min inactive threshold | yes | yes |
| `GetMsg(7)` returns the message and its server time | yes | yes |
| `StreamInfo.Config.Retention` reports `Limits` / `Interest` / `WorkQueue` | yes | yes |
| `UpdateStream` limits → interest | **allowed** | refused (`err_code=10052`) |
| Per-subject limit removal inside the stream shows as a deleted sequence (`num_deleted 1, deleted [2]`) | yes | yes |
| `DeleteMsg(4)` shows as a deleted sequence (`deleted [2 4]`) | yes | yes |
| Purge below 4 moves `FirstSeq` (to 4 on 2.10, to 5 on 2.9: 4 had been deleted) and clears the deleted list | yes | yes |
| Review probe @ 632d109: a stream recreated while an ordered consumer reads it resets the consumer to `last + 1` on the new stream (`new6@6 new7@7 new8@8`) | yes | yes |
| Review probe: mirroring a work-queue stream drains it (`W` `msgs=0`, mirror holds 3); mirroring an interest stream keeps the messages | yes | yes |
| Review probe: a subject-filtered purge shows as interior deletes and leaves `FirstSeq` | yes | yes |
| Review probe: a stream aged out empty keeps `LastSeq` and `LastTime` | yes | yes |
| v0.3.2's position type fails to decode `"opt_seq":"v2"` (Go 1.26.11, the v0.3.2 struct) | n/a | n/a |
| Delete and recreate under the same name: new `Created`, `LastSeq` 0 | yes | yes |

Snapshot restore keeping `Created` and reusing sequences was verified on 2.10.20 in the #213 review and in its
`TestSource_Open_RestoredStream`; it is re-run on 2.9.25 in the implementation.

## Proposed decisions, pending DeVaris

Written in as proposed. Each needs DeVaris's written decision on this PR.

1. **`nats.position.unverifiable` stays fail-closed.** "Document a retention margin" is rejected as
   document-and-defer. The frontier proves continuity while running; a stream that aged out empty proves it at
   Open. What remains unprovable at Open needs the one-shot `acceptFrontier` token, bound to the stream state the
   operator was shown. It is never a standing flag.
2. **v0.3.2's leftover consumer is not auto-deleted.** It is logged as "safe to remove if no other application uses
   `<name>`".
3. **No `allowStreamGap` and no `allowUnverifiedPosition`.** The frontier removes the false positives that made
   them look necessary (quiet subjects, age-out). Per-subject-limit streams are refused. Anything left is accepted
   only by the one-shot `acceptFrontier` token.
4. **Restore to a snapshot taken after `F`, while stopped**, is a known silent path (see Known undetectable case).
   It is carried as an expected-failure test and needs a decision among the listed mitigations or an explicit
   written acceptance.

## Related

- #211 (SDK v0.18.1 migration), #212, #213, #216 (superseded), #214 (reconnect handler: obsolete with the ordered
  consumer, which reconnects itself), #215 (interest-retention loss: resolved by refusing interest retention)
- [Conduit `CLAUDE.md`](https://github.com/ConduitIO/conduit/blob/main/CLAUDE.md), data integrity invariants
  1–7; [Conduit #3503](https://github.com/ConduitIO/conduit/pull/3503) (v0.23 catalog plan)
