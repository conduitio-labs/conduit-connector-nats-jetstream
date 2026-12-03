# Source redesign: limits retention, Conduit's position as the only state

Status: proposed, 2026-12-03; revised after reviews @ 632d109 and @ 3ed2eb3. Decision: DeVaris, 2026-12-03 ("Option A").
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
 "anchor_seq":97,"anchor_time":"2026-12-03T11:00:02.000000005Z"}
```

- `opt_seq: "v2"` is a rollback guard, not data. v0.3.2 decodes positions with `json.Unmarshal` into
  `struct{ OptSeq uint64 "json:\"opt_seq\"" }` (`internal/source/position.go` at v0.3.2, `parsePosition`, lines
  41–53). It ignores unknown fields, so a position without this field decodes as `opt_seq 0`. `getSubscriberOpts`
  (`internal/source/iterator.go` at v0.3.2, lines 64–86) then starts from `deliverPolicy`, which with `new` skips
  everything published during the rollback. With a string in `opt_seq`, the decode fails (`json: cannot unmarshal
  string into Go struct field position.opt_seq of type uint64`, verified with v0.3.2's type) and Open fails with
  `parse position`. So rollback fails closed. v0.3.0 and v0.3.1 use the same type
  (`source/jetstream/position.go:27`), so rollback to them fails closed too. Test: `TestPosition_V032RejectsV2` decodes
  every position the new code writes with v0.3.2's type and expects that error.
- `v`: the format version.
- `subject`: the configured subject the record was read with.
- `stream_seq`: the stream sequence of the record's message (`metadata.Sequence.Stream`).
- `stream_created`: the stream's creation time from stream info at Open (UTC).
- `msg_time`: the server timestamp of the message (UTC).
- `anchor_seq`, `anchor_time`: the **anchor**, the stream's `LastSeq` and `LastTime` (the newest message of any
  subject) as seen by the `verify` that admitted the record's batch. It identifies the stream's history up to that
  point independently of the subject. On a multi-subject stream the anchor is usually much newer than the record's
  own message, so it survives in the stream long after a quiet subject's last message has aged out.

All times are stored with full nanosecond precision and compared with `time.Time.Equal`. The review measured
recreates about 15 ms apart, each with a distinct `Created` at nanosecond precision.

Every record carries a position. Conduit stores the position of the last record it acknowledged. That is the only
input to resume. Unknown versions fail with `nats.position.version` and unparseable positions with
`nats.position.invalid`. The new parser reads `opt_seq` as a number (v0.3.x) or as `"v2"`.

### Open

1. Connect and check the server version (`nats.server_unsupported`).
2. `StreamInfo` (with deleted details) for the configured `stream`. The stream must exist (`nats.stream.not_found`),
   have limits retention, and have a subject filter that covers the configured `subject`
   (`nats.stream.subject_not_bound`). All of these fail closed.
3. With a v2 position, its `subject` must equal the configured `subject` (`nats.position.subject_mismatch`): a
   stream sequence read for one subject says nothing about another.
4. `verify(last = position)` (below).
5. Create an ordered consumer: `FilterSubjects: [subject]`, deliver policy `ByStartSequence` at `stream_seq + 1`, or
   the configured `deliverPolicy` when there is no position.

### Verification (Open, every fetch, and empty fetches)

One function, `verify`, runs:

- at Open, against the stored position;
- on **every fetch**, including fetches that return no messages, before any record of the fetch is returned.

It compares the stream against `last` (the position of the last record returned, the stored position until then)
and against the **anchor** `A` (the stream's `LastSeq`/`LastTime` at the previous `verify`, the stored anchor at
Open). Each run costs one `StreamInfo` with deleted details and at most two `GetMsg` calls, and refreshes `A` in
memory. Every failure is closed.

| Check | Error |
| --- | --- |
| `stream.Created != stream_created` | `nats.stream.recreated` (deleted and created again) |
| `stream.LastSeq < A.seq`, `stream.LastTime < A.time`, or `stream.LastSeq < last.stream_seq` | `nats.stream.recreated` (the stream's history went backwards: replaced by an older copy) |
| retention is not `limits`; the subject is no longer covered by the stream's subjects | `nats.stream.retention_unsupported`; `nats.stream.subject_not_bound` |
| **Anchor check.** The message at `A.seq` exists and its time ≠ `A.time` | `nats.stream.recreated` (restored from a backup, sequence reused) |
| **Position check.** The message at `last.stream_seq` exists and its time ≠ `msg_time` | `nats.stream.recreated` |
| **Continuity.** The history up to `A.seq` is proven unchanged when any of these holds: the message at `A.seq` exists with time `A.time`; or the stream aged out empty with `LastSeq == A.seq` and `LastTime == A.time`; or the message at `last.stream_seq` exists with time `msg_time`. When none holds, because both messages are gone and the stream has moved on: | `nats.position.unverifiable`, unless accepted (see below) |
| For each jump between consecutive sequences `prev → next` with `next > prev + 1` (the first jump starts at the stored position), a removal inside it: `FirstSeq > prev + 1` or a deleted sequence in `(prev, next)` | `nats.stream.truncated`, unless `allowStreamGap` |

Why this closes the gaps the reviews found:

- **Restore while caught up and idle** (review @ 3ed2eb3). The probe:
  1. publish `old1..3`, back up, publish `later1@4 later2@5`;
  2. the position is 5 and the source is idle at 6;
  3. remove and restore (`Created` kept, `last=3`), then publish `new1..new4`.

  The consumer resets and delivers `new3@6` with consumer sequence 1, which is indistinguishable from a first
  delivery, so reset detection cannot be the trigger. Under this design the trigger is gone. The empty fetches
  while idle run `verify`, which sees `LastSeq 3 < A.seq 5` as soon as the restore lands. If publishing outruns
  the next check, the first fetch that returns `new3@6` runs the anchor and position checks against message 5,
  which is now `new2` with another time. Either way the source stops before any record of the new history is
  returned. Test: `TestRead_StreamRestoredWhileIdle` (the review's exact sequence, with a guard marker on the anchor
  check), plus `TestRead_StreamRestoredWhileIdle_FastPublish` (publish before the next empty fetch).
- **Restore or recreate while running.** The same checks on every fetch. A recreate changes `Created`; a restore
  regresses `LastSeq`/`LastTime` or fails the anchor or position check. Tests: `TestRead_StreamRecreatedWhileRunning`,
  `TestRead_StreamRestoredWhileRunning`.
- **No reset detection needed.** The checks run on every fetch, so the design no longer depends on noticing that
  the ordered consumer reset.
- **Jumps only.** A contiguous batch `6,7,8` after `last = 5` can see `FirstSeq = 7` because 6 aged out after
  delivery. That is not a gap, and the truncation rule does not fire.
- **Ack-ahead cannot occur.** On a limits stream an ack removes nothing, and comparisons are always against
  Conduit's position.
- **Empty streams** report `deleted=[0]` on both server versions (review). That is harmless to the `(prev, next)`
  test, and the property-test generator includes it.

### Quiet subjects and the one-shot acceptance

Without the anchor, a multi-subject `MaxAge` stream whose configured subject is quiet for longer than `MaxAge`
would fail `nats.position.unverifiable` on every restart. Every running reset would fail too, because the
position's message ages out while other subjects keep publishing. With the anchor:

- **While running**, `A` is refreshed on every fetch, so it is at most one fetch interval old. It ages out only if
  `MaxAge` is shorter than the fetch interval, or if the whole stream is quiet, and then the aged-out-empty
  equality proves continuity. Quiet subjects do not trip `verify` while running.
  Test: `TestRead_QuietSubject_ResetsAndRestarts` (multi-subject stream, `MaxAge` 2s, quiet subject, server restart
  and leader-change style reset).
- **At Open**, `A` is the anchor stored with the last record. It is newer than that record's own message, but it is
  still from when the last record was emitted. If the subject was quiet for longer than `MaxAge` and the stream
  kept moving, both the anchor's message and the position's message have aged out. Nothing in the stream can then
  tell this history from a restore that reused those sequences: a restore keeps `Created`, and its new messages
  have later times.
  - Gaps are still detected separately. If `FirstSeq ≤ stream_seq + 1` there is none.
  - The undecidable question is only identity, so the source fails closed with `nats.position.unverifiable`. The
    message names `stream_seq`, `msg_time`, the anchor, `FirstSeq` and the stream's `MaxAge`.
  - Test: `TestOpen_QuietSubjectAgedOut`.

The opt-in for that case is **one-shot**, not a standing flag. A standing flag would switch restore detection off
for good:

- The error prints a token: `<stream_seq>@<msg_time>`. The operator sets `acceptUnverifiedPosition` to exactly that
  token.
- The source accepts the unverifiable state only when the stored position's `stream_seq` and `msg_time` equal the
  token, logs the acceptance at error level, and continues. It does not accept any other position or any other
  failure (`recreated` and `truncated` still apply).
- From the next record on, positions carry a new `stream_seq` and a fresh anchor, so the token never matches again.
  It is inert, and the README tells the operator to remove it.
- Limitation, stated plainly: Conduit stores a position only with a record. Restarts before the subject's next
  record reuse the same stored position, so the same token applies to them too. A restore within that window is
  not detected, because the operator has accepted that exact position. The window closes with the next record.
- Test: `TestOpen_AcceptUnverifiedPosition_OneShot` checks three things:
  - a wrong token is refused;
  - the right token is accepted once;
  - after a new record, the old token no longer applies (the next unverifiable state fails again).

### Reading while running

The source fetches batches from the ordered consumer and runs `verify` on every fetch, empty or not, before
returning any of its records. The ordered consumer delivers in stream order, and nats.go recreates it from the last
delivered stream sequence when it detects a consumer-sequence gap or lost heartbeats. That reset is what makes a running
recreate or restore dangerous, which is why `verify` runs on every fetch, including empty ones (see Verification). Reset
behaviour on server restart, half-open connections and leader changes is verified by `TestRead_ServerRestart`,
`TestRead_HalfOpen` and `TestRead_LeaderStepdown`.

- **Why one check after the fetch is enough for gaps.** Delivery is in stream order. A message of the subject
  inside a jump that existed when the consumer passed it would have been delivered. So it was removed before then,
  and every removal shows either as `FirstSeq` moving past it or as a deleted sequence. This was verified for:
  - per-subject limits;
  - `DeleteMsg`;
  - purge;
  - a subject-filtered purge, which shows as interior deletes, `del=[3 4 6 8 12]`, and does not move `FirstSeq`.
- **False positives.** A removed sequence inside a jump may belong to another subject. The source cannot see the
  subject of a removed message, so it stops. `allowStreamGap` is one setting for Open and running (multi-subject
  false positives happen while running, so an Open-only flag would leave those streams unusable). Every accepted
  gap is logged with its sequence range and counted.
- **Cost.** One `StreamInfo` and at most two `GetMsg` per fetch, empty fetches included (about one round per fetch wait
  while idle). Deleted details are bounded by the stream's interior deletes. The cost is measured with benchi before
  certification.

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
  detected at Open and on every fetch, and the source stops with a code unless the operator opted into the gap.

There is nothing to nak on stop, no redelivery path, and no ack wait.

### External-state catalogue

Each case has a real-NATS test (names are the planned ones). A case that cannot be made safe stays in the suite as
an expected failure.

| Case | Behaviour | Test |
| --- | --- | --- |
| Stream deleted (pipeline stopped) | Open: `nats.stream.not_found` | `TestOpen_StreamDeleted` |
| Stream deleted while running | next batch's `StreamInfo` fails: `nats.stream.not_found` | `TestRead_StreamDeletedWhileRunning` |
| Recreated while running (consumer resets to `last + 1` on the new stream) | per-fetch `Created` check: `nats.stream.recreated` | `TestRead_StreamRecreatedWhileRunning` |
| Restored from a snapshot while running (`Created` kept) | `LastSeq`/`LastTime` regression, or the anchor or position message time: `nats.stream.recreated` | `TestRead_StreamRestoredWhileRunning` |
| Restored while caught up and idle (the consumer resets to consumer sequence 1 before its first delivery) | empty-fetch `verify` (regression) or the first non-empty fetch (anchor/position time): `nats.stream.recreated`, before any record of the new history | `TestRead_StreamRestoredWhileIdle`, `TestRead_StreamRestoredWhileIdle_FastPublish` |
| Quiet subject on a multi-subject `MaxAge` stream, running resets | proven by the anchor; no error | `TestRead_QuietSubject_ResetsAndRestarts` |
| Quiet subject longer than `MaxAge`, restart | `nats.position.unverifiable`; one-shot `acceptUnverifiedPosition` token | `TestOpen_QuietSubjectAgedOut`, `TestOpen_AcceptUnverifiedPosition_OneShot` |
| Recreated, same name (new creation time, sequences restart) | `nats.stream.recreated` | `TestOpen_StreamRecreated`, with the message at the position deleted too: `TestOpen_StreamRecreated_PositionMessageGone` |
| Restored from a snapshot taken before the position, new messages reuse sequences | `nats.stream.recreated` (message time) | `TestOpen_StreamRestored` (snapshot/restore through `$JS.API`) |
| Restored from an older snapshot, nothing published since | `nats.stream.recreated` (last sequence) | `TestOpen_PositionPastLastSeq` |
| Messages after the position aged out or purged while stopped | `nats.stream.truncated` | `TestOpen_Truncated_Limits`, `TestOpen_Truncated_Purge` |
| Messages before the position aged out (normal) | resumes | `TestOpen_PrefixAgedOut` |
| A message of the subject removed while running (limits, per-subject limit, `DeleteMsg`, subject-filtered purge) | `nats.stream.truncated` before the next record is returned | `TestRead_GapWhileRunning_{MaxMsgs,PerSubject,DeleteMsg,PurgeSubject}` |
| Message aged out after delivery inside a contiguous batch | no error | `TestRead_ContiguousBatchAgedOut` |
| Position's message aged out, stream aged out empty (`LastSeq` and `LastTime` match) | resumes | `TestOpen_AgedOutEmpty_Continuous` |
| Position's message aged out, anchor message present | proven by the anchor; resumes | `TestOpen_PositionMessageAgedOut_AnchorPresent` |
| Position's and anchor's messages aged out, newer messages present | `nats.position.unverifiable` (one-shot token) | `TestOpen_PositionMessageAgedOut` |
| Pipeline `subject` changed (stored position read for another subject) | `nats.position.subject_mismatch` | `TestOpen_SubjectChanged` |
| Stream's subjects edited to drop the subject, at Open and while running | `nats.stream.subject_not_bound` | `TestOpen_SubjectNotBound`, `TestRead_SubjectUnboundWhileRunning` |
| `max_msgs_per_subject` with `discard new` | the publisher is refused when the subject is full; the source is unaffected and delivers what is stored | `TestRead_DiscardNewPerSubject` |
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
| `legacyPosition`, `allowStreamGap`, `acceptUnverifiedPosition` | as described above; `allowStreamGap` is one setting for Open and running; `acceptUnverifiedPosition` takes the one-shot token from the error |

### Errors

Every code goes in the README table with what to do: `nats.server_unsupported`, `nats.stream.not_found`,
`nats.stream.retention_unsupported`, `nats.stream.subject_not_bound`, `nats.stream.recreated`,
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
- **Messages removed while running.** Per-batch gap check (fails closed). Multi-subject false positives fail
  closed, with `allowStreamGap` as the named opt-in.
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
- Unit and property tests: position round trip; the gap-detection function over generated sequences of deliveries
  and removals (no gap missed, no gap reported on a contiguous single-subject stream).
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

The reviewer's recommendations @ 632d109, written in as proposed:

1. **`nats.position.unverifiable` stays fail-closed.** "Document a retention margin" is rejected
   (document-and-defer). Two things prove continuity without any opt-in:
   - the anchor (Position, Verification), which covers quiet subjects while running and in most restarts;
   - a stream that aged out empty keeps `LastSeq` and `LastTime`.

   What remains unprovable (both messages aged out and the stream moved on) needs the one-shot
   `acceptUnverifiedPosition` token, never a standing flag.
2. **v0.3.2's leftover consumer is not auto-deleted.** It is logged as "safe to remove if no other application uses
   `<name>`".
3. **`allowStreamGap` is one setting for Open and running.** Each accepted gap is logged with its sequence range
   and counted.

## Related

- #211 (SDK v0.18.1 migration), #212, #213, #216 (superseded), #214 (reconnect handler: obsolete with the ordered
  consumer, which reconnects itself), #215 (interest-retention loss: resolved by refusing interest retention)
- [Conduit `CLAUDE.md`](https://github.com/ConduitIO/conduit/blob/main/CLAUDE.md), data integrity invariants
  1–7; [Conduit #3503](https://github.com/ConduitIO/conduit/pull/3503) (v0.23 catalog plan)
