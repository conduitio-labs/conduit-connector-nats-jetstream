# Source redesign: limits retention, Conduit's position as the only state

Status: proposed, 2026-12-03; revised after reviews @ 632d109, @ 3ed2eb3, @ bf3452f, @ d02df0f, @ 1273e2c
and @ 7856191. Decision: DeVaris, 2026-12-03 ("Option A"). It supersedes the approach of the pull requests 211,
212, 213 and 216, which are closed when the implementation PR opens. Roadmap: Conduit v0.23, "NATS JetStream
source and destination (certified from labs `nats-jetstream`)", planned in
[Conduit #3503](https://github.com/ConduitIO/conduit/pull/3503).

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

- `F`, and the accepted waiver `W` (a set of sequences, empty unless a token was accepted; see below);
- `ref`, the stream sequence of the last record returned: `rk.seq` for this fetch, `last.stream_seq` for an empty
  fetch (the stored position until something is returned);
- the fetch's records `r1..rk` (possibly none);
- three server reads, **in this order**:
  1. `A = StreamInfo`;
  2. `n`, the **next** message of the subject filter at or after `ref + 1`;
  3. `B = StreamInfo` (with deleted details);
- one read of the message at `F.seq` (or at the token's `T.seq` while a waiver is active).

**Leader reads.** nats.go's `GetMsg` and `GetLastMsgForSubject` switch to `DIRECT.GET` when the stream has
`AllowDirect` (nats.go v1.48.0 `jetstream/stream.go:539`), and any replica may answer a direct get, including a
lagging follower. `n` and the message at `F.seq` are therefore read with the leader-served
`$JS.API.STREAM.MSG.GET.<stream>` API: `{"next_by_subj": subject, "seq": ref + 1}` for `n`, and `{"seq": F.seq}`
for `F`. They are never read with a direct get. `StreamInfo` is served by the leader. Test: an R3 case in
`TestRead_LeaderStepdown` with `AllowDirect` on.

**Why `next_by_subj` and not `last_by_subj`** (review @ 1273e2c, verified on both servers, file and memory
storage). Once a subject's newest message is deleted, `last_by_subj` returns `404` (`err_code 10037`) for the
subject, and for wildcard filters that match it, even while older messages of the subject still exist. The 404
lasts until the subject gets a new message:

- `a@1 a@2 a@3`, delete 3: `last_by_subj(a)` returns none, but `next_by_subj(a, seq=2)` returns 2.

`next_by_subj` from `ref + 1` asks the question `advance` needs answered directly: "is there an undelivered message
of the subject?" The review's stress run injected publishes, tail deletes, subject purges with keep and floods of
another subject between the reads, 120 to 200 iterations per run. It found violations of "F advanced past a live
message" with `last_by_subj` on both versions, and 0 with `next_by_subj` in the same runs.

Every failure is closed. The checks, in order:

| # | Check | Error |
| --- | --- | --- |
| 1 | In both `A` and `B`, `Created == stream_created`; retention, per-subject limits and subject binding as at Open. And `B.LastSeq ≥ A.LastSeq ≥ F.seq` | `nats.stream.recreated`; the Open codes |
| 2 | **Consistency of `B`**: when `B.Msgs > 0`, `B.Msgs + len(B.Deleted) == B.LastSeq − B.FirstSeq + 1`. Empty streams (`B.Msgs == 0`) are exempt in exactly two shapes: emptied (`FirstSeq == LastSeq + 1`, after a purge, an age-out or deleting the only message) and never written (`FirstSeq == LastSeq == 0`). Any other shape with `Msgs == 0` fails | `nats.stream.state_inconsistent` |
| 3 | Identity, one of: (a) the message at `F.seq` exists with time `F.time`; (b) the stream is aged out empty exactly at `F` (`B.Msgs == 0`, `B.LastSeq == F.seq`, `B.LastTime == F.time`); (c) **while running only**, a previous `verify` of this run proved (b) at the current `F` (the in-memory flag `E`), and now `B.FirstSeq ≥ F.seq + 1` and `B.LastSeq ≥ F.seq`: the stream has had messages appended after being empty at `F`. While a waiver is active, (a) and (b) run against the token's `T` instead | the message exists with another time, or `B.LastSeq < F.seq`: `nats.stream.recreated`. It is gone and none of (a)–(c) holds: `nats.position.unverifiable` |
| 4 | Coverage, read from `B`: no sequence that the source did not deliver and that is not in `W` was removed in `(F.seq, r1.seq)` or between consecutive records. When `advance` will move `F` to `A.LastSeq` (below), the same holds over `(F.seq, A.LastSeq]`. A removal is `B.FirstSeq` passing into the range, or a deleted sequence of `B` inside it | `nats.stream.truncated` |

Then `advance`, the only place `F` changes:

- If `n` is none, or `n.seq > A.LastSeq`, the stream held no undelivered message of the subject up to
  `A.LastSeq`: set `F = (A.LastSeq, A.LastTime)`.
- Otherwise, if the fetch returned records, set `F = (rk.seq, rk.msg_time)`. Otherwise `F` is unchanged.
- Once `F.seq ≥ T.seq`, the waiver `W` is dropped.

**Why the order makes `advance` safe.** Let `t_A < t_n < t_B` be the times of the three reads, and let `m` be a
subject message with `ref < m.seq ≤ A.LastSeq` that the source did not deliver.

- `m` was published before `t_A`, because `A.LastSeq ≥ m.seq` and sequences are assigned in order.
- If `m` still existed at `t_n`, then `n` is a subject message with `ref < n.seq ≤ m.seq ≤ A.LastSeq`. That can be
  `m` or an earlier undelivered one. So `advance` does not move `F` past `A.LastSeq`. It moves `F` at most to `rk`,
  which is below `m`.
- If `m` was removed before `t_n`, `B`, read after `t_n`, shows the removal, as `B.FirstSeq > m.seq` or as a deleted
  sequence. Check 4 then fails over `(F.seq, A.LastSeq]`. This step relies on `B` showing every removal, which
  check 2 enforces.
- A subject message published after `t_A` has `seq > A.LastSeq`, and `F` never moves past `A.LastSeq`.
- If the stream was replaced between `A` and `B` (a restore), check 1's `B.LastSeq ≥ A.LastSeq` fails, or `B`'s
  `Created` differs. Without that check, removals above `B.LastSeq` would show in no deleted list, and only the next
  fetch's identity check would catch it.

**Why check 2 exists** (review @ 1273e2c). On 2.9.25 with memory storage, deleting the stream's last message never
appears in `deleted`: the stream reports `first=1 last=4 msgs=3` with no deleted list. The claim "a removal always
shows as `FirstSeq` or a deleted sequence" is false there, and the consistency equation catches the hidden removal.
The source fails closed with `nats.stream.state_inconsistent`, whose fix text says to use file storage or a newer
server. File storage on both versions, and memory storage on 2.10.20, showed every tail delete, subject purge
(with keep), full purge (`first=4 last=3`), sequence purge and `MaxMsgs` age-out in `B`. A tail delete survives a
server restart, with no `LastSeq` regression.

**Real-server test plan for the `advance` race.** Each test injects the step between `verify`'s reads through a
test hook. Each runs on 2.9.25 and 2.10.20, with file and with memory storage:

- `TestRead_AdvanceRace_DeleteBetweenCalls`: `m` deleted between `A` and `n`. Expect `truncated`.
- `TestRead_AdvanceRace_PublishBetweenCalls`: `m` published between `A` and `n`. Expect `F ≤ A.LastSeq`, and `m`
  delivered.
- `TestRead_AdvanceRace_SubjectLastDeleted`, the review's repro:
  1. `a@1` is delivered (`F = ref = 1`), `a@2` is undelivered, then `b@3`, so `A.LastSeq = 3`;
  2. between `A` and `n`, `a@4` is published and deleted.

  Expect `n = 2`, so `F` does not move past 2, and `a@2` is delivered.
- `TestRead_HiddenTailDelete` (2.9.25, memory): the stream's last message is deleted. Expect
  `nats.stream.state_inconsistent`. On file storage and on 2.10.20 memory storage, expect the deletion to show in
  `B` and no error unless it is an undelivered subject message.
- `TestRead_RestoreBetweenReads`: a restore between `A` and `B`. Expect `recreated` from check 1.

The property test for `verify` and `advance` runs against the real servers, not against a model of them. A
generator produces histories of publishes, deliveries, age-out, deletes, purges, restores and recreates. It
interleaves them with `verify`'s three reads, and applies them to a live 2.9.25 and a live 2.10.20 server. The
oracle: no record is ever delivered with a sequence ≤ the in-memory `F`, and every removal of an undelivered
subject message outside `W` stops the source.

Why this is sound overall:

- **Truncation means one thing.** "A message of the subject that the source needed and never delivered was removed."
  Check 4 looks only above `F`. Coverage guarantees that nothing at or below `F` is missing. A sequence removed above
  `F` that the source did not deliver could be the subject's, and the source cannot see a removed message's
  subject, so it stops.
- **Quiet subjects do not trip truncation while running** (confirmed @ d02df0f). When the subject has nothing
  undelivered, `F` advances to `A.LastSeq` on every fetch, including empty ones. Other subjects' age-out stays
  below `F`. Test: `TestRead_QuietSubject_NoFalseTruncation`, with a guard on `advance`.
- **Identity while running.** `F` is at most one fetch interval old, so its message is normally present (clause a).
  A stream that ages out completely is covered by clause (b) while it stays empty.
- **A stream that ages out empty and then receives a message, while running** (review @ 7856191, finding A). Clause
  (b) stops holding at the first publish: `B.LastSeq > F.seq`, and the message at `F` is gone. While the stream is
  empty, `advance` cannot move `F` either, because `A.LastSeq == F.seq`. Without clause (c), every stream whose
  traffic pauses for longer than `MaxAge` would stop a running source on its next message. Clause (c) carries
  "verified aged-out-empty at `F`" as the in-memory flag `E`. `E` is set when clause (b) passes and cleared whenever
  `F` changes. With `E` set, the source accepts the missing message at `F` when the stream only grew after `F`:
  `FirstSeq ≥ F.seq + 1` and `LastSeq ≥ F.seq`. Every sequence above `F` is then new since the empty state, and
  check 4 still examines removals above `F`, so a new message that ages out before it is fetched is `truncated`,
  not silent. Then `advance` runs as usual and moves `F` off the empty point.
  - What (c) cannot see: a restore during the window between the empty `verify` and this one, to a snapshot that
    contains the empty state. That is the Known undetectable case, bounded here by one fetch interval.
  - `E` lives in memory only. After a restart, the stored `F` is the last record's frontier, and a stream that aged
    out empty since then is the restart-after-quiet case, with the token.
  - Test: `TestRead_StreamAgedOutEmptyThenPublish`, on 2.9.25 and 2.10.20, file and memory storage:
    1. publish `a@1 b@2`;
    2. let the stream age out empty with `verify` running;
    3. publish `b@3`, then `a@4`;
    4. expect no stop, with `a@4` delivered.

    It is paired with `TestRead_StreamAgedOutEmptyThenRestore` (expected failure, inside the undetectable window)
    and with a guard on clause (c).
- **Restore while caught up and idle** (confirmed @ d02df0f), and **recreate or restore while running after the
  fetch has passed the destroyed messages**: check 1 or check 3. Tests:
  - `TestRead_StreamRestoredWhileIdle` and `TestRead_StreamRestoredWhileIdle_FastPublish`;
  - `TestRead_StreamRecreatedWhileRunning` and `TestRead_StreamRestoredWhileRunning`.

  A restore that destroys messages the source has not fetched yet is the Known undetectable case below.
- **No reset detection and no `LastTime` regression check.** `verify` runs on every fetch. `LastTime` is compared
  only for equality (the aged-out-empty case), because an R3 leader change with clock skew can give a newer
  message an earlier time.
- **Ack-ahead cannot occur.** On a limits stream an ack removes nothing, and `F` and the resume point come only
  from Conduit's stored position.
- **Empty-stream shapes** (measured in the review on both versions, both storage types):

  | Case | File storage | Memory storage |
  | --- | --- | --- |
  | Never written | `first=0 last=0 msgs=0 deleted=[0]` | `first=0 last=0 msgs=0 deleted=[]` |
  | Emptied (purged, aged out, only message deleted) | `first=L+1 last=L msgs=0 deleted=[]` | same |

  Emptied streams satisfy the equation on their own. The never-written shape, which a new pipeline on a fresh
  memory stream reads at Open, is the second exemption in check 2. Tests: `TestOpen_NeverWrittenStream` (file and
  memory) and `TestOpen_EmptiedStream`, on both versions. The generator includes both shapes.
- **Wildcard filters**: `next_by_subj` with a wildcard filter (`a.*`) returns the first message at or after the
  given sequence of any matching subject. Verified in the review @ 7856191 on both versions, which is what `advance`
  needs. Regression test: `TestRead_NextBySubject_FilterForms` (literal, `*`, `>` and mixed filters).

### Restart after a quiet period, and the one-shot acceptance

At Open, `F` is the frontier stored with the last record, and nothing advanced it while the pipeline was stopped.
If the subject was quiet for longer than `MaxAge` while other subjects kept publishing, check 3 gives
`nats.position.unverifiable`, and check 4 may report removals above `F` that belonged to other subjects. While
stopped, neither can be proven, so the source fails closed. On such a stream this happens on **every** restart that
follows a quiet period longer than `MaxAge`, and the README says so. The README also says that a `MaxAge` longer
than the subject's longest expected quiet period plus downtime avoids it.

The error shows exactly what would be waived:

- the stored `F`;
- `T = <B.LastSeq>@<B.LastTime>`, the stream's last message;
- the **missing set** `M`: every sequence in `(F.seq, T.seq]` that is removed (below `B.FirstSeq`, or in `B`'s
  deleted list) and that no record of the source returned. It is printed as ranges.

The token is `T` plus `M`. `M` is printed in full when short, or as `sha256:<hex>` of its canonical range list
when it is longer than a fixed limit, with the ranges in the log line:

```yaml
acceptFrontier: "47@2026-12-03T16:01:50.853938050Z;missing=2-36"
```

**Tokens never waive an identity change.** A token is offered, and accepted, only when every failure of the stored
position is one of these two:

- `nats.position.unverifiable`: the message at `F` is gone and nothing proves continuity;
- `nats.stream.truncated`: sequences above `F` are missing.

It is never offered or accepted for `nats.stream.recreated` (a different `Created`, a different message at `F`, or
`LastSeq < F.seq`), for `nats.stream.state_inconsistent`, or for any Open refusal. Those mean a different stream or
an unreadable state, and the only remedy is a position reset by the operator. A token's missing set lists sequences
of the same stream identity, `Created` equal to the position's. Without this rule, a restore to a snapshot taken
before `F` and then republished would get a token with `M = ∅`, and resuming at `stream_seq + 1` would skip the
republished messages that reuse sequences at or below `stream_seq`.

On applying a token, at this Open or any later one, all of the following must hold:

- checks 1 and 2 pass (same `Created`, readable state), and the stored position's only failures are `unverifiable`
  and/or `truncated`;
- the message at `T.seq` exists with time `T.time`, or the stream aged out empty exactly there;
- the **current** missing set in `(F.seq, T.seq]` equals the token's `M` exactly.

If any of these fails, the source fails closed with a new error and a new token. When they all hold, the source:

- sets the waiver `W = M`;
- uses the message at `T` as the identity anchor for check 3 while `W` is active;
- logs the waived sequences at error level;
- continues.

**`F` does not move.** Acceptance is not delivery. `F` stays at the stored value, and only `advance` moves it, per
delivered and verified record. Check 4 treats exactly the sequences in `W` as delivered, and nothing else. Subject
messages that still exist after the stored position are delivered in order. Any removal in `(F, T]` that is not in
`W` fails closed, for example a message aged out after acceptance and before the consumer reached it. `W` is
dropped when `F` passes `T`.

This waives exactly the removals the operator was shown, and nothing else:

- **A later removal is never waived** (review @ d02df0f, item 3). Sequence of events:
  1. The operator accepts `M = 2-36`, and `m@37` is delivered.
  2. The process crashes before Conduit stores `m`.
  3. `m` ages out.
  4. At restart 2 the current missing set is `2-37 ≠ M`, so the source stops with a new error naming 37. The
     operator sees that `m` is gone.
- **A removal after acceptance and before delivery is never waived** (review @ 1273e2c, blocker 2). If accepting
  moved `F` to `T`, the oldest undelivered subject messages in `(F, T]` would sit below `F` and their age-out would
  go unseen. Those are the messages next in line to age out, on exactly the streams that produce tokens. With `F`
  unmoved and only `W` waived, such an age-out is a removal outside `W`, and check 4 stops with `truncated`.
- **A restore after acceptance is never waived**: it rewrites or regresses the message at `T`, so the identity check
  against `T` fails with `recreated`. That covers the earlier review's restart-2 sequence.
- **Age-out between acceptance and a crash** changes `M`. Re-applying the token after a crash therefore usually
  needs a new token. That is fail-closed and shows the operator the new range each time.
- **A restart while `W` is active ends fail-closed with a new token**, not with the same token applied again.
  Positions carry `F` as it stood for each record, and `advance` moves `F` per delivered record inside `(F, T]`.
  At the restart, the missing set above the stored `F` is a subset of `M`, or it has new removals, so the old token
  never matches. The source fails closed and prints the current state, and the operator accepts again with what is
  shown. Once `F` passes `T`, nothing is missing above it, and the token is not consulted. The README tells the
  operator to remove it then.

Test: `TestOpen_AcceptFrontier`. It covers:

- a wrong `T` or `M` is refused;
- the right token is accepted, `F` does not move, and only `M` is waived;
- **a token cannot pass `recreated`**: restore to a snapshot taken before `F`, republish, and expect `recreated`
  with no token offered. A hand-built token is rejected as well;
- a restart while `W` is active gives a new error and a new token;
- a subject message in `(F, T] \ M` that ages out after acceptance and before delivery: `truncated`;
- the review's age-out restart 2 (`m@37`) fails with a new token naming 37;
- a restore after acceptance fails with `recreated`;
- the hash form for long missing sets.

No durable consumption is needed, because the token is bound to the stream's exact state, which records its use.
Re-applying it can accept only the identical state, so it waives nothing new. If review still wants real durable
consumption, the option is a NATS KV entry per pipeline written before the first delivery, which would be a second
store to justify.

### Known undetectable case: a restore that destroys messages the source has not fetched

The statement, precisely:

- Take a restore of the stream to a snapshot that contains the source's current frontier `F` (the stored `F` at
  Open, or the in-memory `F` while running).
- The snapshot lacks messages of the subject that were published after `F` and that the source has not fetched.
- That restore is undetectable, while stopped and **while running**.
- The restored stream is a consistent continuation of everything the source verified: the same `Created`, the
  message at `F` unchanged, and nothing above `F` missing from it.
- The destroyed messages are lost for every reader. The source fails to report it.

The window is wide:

- **While stopped**, the stored `F` is the last acknowledged record's frontier, not the newest verified state, so
  the window covers the whole idle time before the stop and all the time stopped.
- **While running**, it covers messages published since the last `verify` that advanced `F`, which is up to one
  fetch wait. It is longer under Conduit backpressure, when the source is not fetching.

Review probes on both servers:

- **Stopped.** `a1..a5` with `F` at 5, `b6..b10`, backup, `a_unread@11`, `b12`, `rm` and restore (`last=10`), then
  `b'11 b'12`. Open passes, and nothing is delivered after it.
- **Running, no fetch between the steps.** Read `[a1..a5]` with `F=5`, backup (`last=5`), `a_unread@6`, `rm` and
  restore, then `a_new@6`. Delivered: `[a_new@6]`, with every `verify` passing.

Both variants stay in the suite as expected failures that assert the silent loss:
`TestOpen_RestoreAfterFrontier_ExpectedFailure` and `TestRead_RestoreAfterFrontier_ExpectedFailure`, in the pattern
of the Postgres connector's `test/externalstate`.

No fail-closed decision point exists for this case. The source cannot tell a restored continuation from a real one,
and refusing every Open is not an interim. So the October rule's fail-closed interim cannot be met, and this
**needs DeVaris's explicit written decision on this PR**. The options:

1. **Advisory detection (partial, best effort, proposed as hardening; detail below).** While running, subscribe to
   the stream's restore, delete and create advisories and fail closed on any. Delivery is at most once, so this
   turns the running variant into a refusal only when the advisory arrives, and it guarantees nothing. It cannot
   cover the stopped variant unless an operator-created stream captures the advisories, and it misses file-level
   restores.
2. **Wall-clock bound.** Rejected (review): every idle stream has a `LastTime` before the stop time, so it trips on
   normal restarts and trains operators to paste tokens.
3. **Server fingerprint.** A stream incarnation or restore counter that a restore changes. It does not exist, and
   `Created` survives a restore (verified). This is the only route to real detection. A draft feature request is
   below; it is not filed.
4. **Written acceptance.** Scoped to "a restore destroys these messages for every reader". Both expected-failure
   variants stay in the suite, and the upstream request from 3 is filed and linked. The reviewer recommends this,
   together with 1 as hardening.

#### Proposed hardening: advisory detection (pending DeVaris)

The source subscribes to these advisories for its stream, and to nothing else:

- `$JS.EVENT.ADVISORY.STREAM.RESTORE_CREATE.<stream>` and `$JS.EVENT.ADVISORY.STREAM.RESTORE_COMPLETE.<stream>`;
- `$JS.EVENT.ADVISORY.STREAM.DELETED.<stream>` and `$JS.EVENT.ADVISORY.STREAM.CREATED.<stream>`.

It subscribes **before Open's first `StreamInfo`**, so an event that lands during Open is not missed between the
first read and the subscription. On any of these advisories, the source fails closed before returning another
record, with `nats.stream.admin_event`. The error names the advisory and tells the operator to check for lost
messages and to restart, with a fresh `acceptFrontier` token if one is needed.

Verified in the review on 2.9.25 and 2.10.20, with identical sets:

- a restore emits `RESTORE_CREATE`, then `CREATED`, then `RESTORE_COMPLETE` for the stream;
- `stream rm` emits `DELETED`;
- a backup emits `SNAPSHOT_CREATE` and `SNAPSHOT_COMPLETE`, which are not subscribed: a backup changes nothing;
- **purge and message delete emit no stream advisory**, only the account-wide API audit
  (`$JS.EVENT.ADVISORY.API`);
- age-out emits nothing.

**No API-audit subscription.** The API audit carries every JetStream API call in the account, with request and
response bodies. That includes this source's own two `StreamInfo` calls and its message reads on every fetch, so
it would amplify per fetch across every source in the account. It would also add nothing to safety:

- a purge or delete of an undelivered subject message is already caught by check 4;
- the audit would only add false stops for purges of history the source has already delivered.

**At most once, best effort, never a guarantee.** The advisories travel over core NATS. Nothing replays them, and
they are missed:

- if they are published before the subscription exists, or while the pipeline is stopped;
- during a disconnect: reconnecting restores the subscription, not the missed messages;
- when the server drops a slow consumer.

They can also arrive after a `verify` that already passed, so a few records of a restored history can be returned
before the stop. This hardening therefore turns some silent cases into a refusal and proves nothing. `verify`
remains the only safety mechanism, and nothing in the design relies on an advisory arriving. Every reconnect is
logged as an "advisory coverage gap", with the disconnected interval. The reconnect and ordering cases are reasoned
from core NATS semantics and not probed.

Permissions: the subscription needs permission on `$JS.EVENT.ADVISORY.STREAM.*.<stream>`. If it is refused, the
source logs loudly that the hardening is unavailable and continues, because it guards nothing `verify` relies on.
Whether to require the permission is part of the decision; the reviewer recommends this fail-open-with-log.

Tests:

- `TestRead_AdvisoryRestore_FailsClosed`;
- `TestRead_AdvisoryDeleted_FailsClosed`;
- `TestOpen_AdvisorySubscribedBeforeVerify`: the subscription exists before Open's first `StreamInfo`;
- `TestRead_AdvisoryReconnectLogsGap`;
- `TestRead_AdvisoryPermissionDenied`.

#### Draft NATS feature request (not filed)

> **Title:** JetStream: expose a stream incarnation / restore generation in StreamInfo
>
> **Problem.** A client that resumes reading a stream from a stored stream sequence cannot tell whether the
> stream was restored from a snapshot since it last read. `StreamInfo.Created` is preserved by `nats stream restore`
> (verified on 2.9.25 and 2.10.20), and after a restore new publishes reuse sequence numbers. A reader whose stored
> position falls inside the restored snapshot sees a consistent stream and silently misses the messages that the
> restore destroyed. They existed before the restore, sat above the snapshot's last sequence, and the reader had
> not read them yet. Integration tools (CDC pipelines, connectors) need to detect this to report data loss instead
> of continuing silently.
>
> **Proposal.** Add to `StreamInfo` (and to the stream state in snapshots) a value that changes on every restore and
> on every stream (re)creation, and is otherwise stable for the stream's life. For example:
>
> - `incarnation`: a random ID or a monotonically increasing generation, assigned at create and re-assigned on
>   restore; and/or
>
> - `restored`: the time and source of the last restore.
>
> It must survive server restarts, leader changes and scaling (it belongs to the stream's persisted state), and it
> must differ after `stream rm` + `stream restore` even when the restore keeps `Created`.
>
> **Use.** A reader stores the incarnation with its position and refuses to resume when it differs, so a restore
> becomes an explicit operator decision instead of silent loss.
>
> **Alternatives considered.** `Created` (kept by restore). Message timestamps (consistent after a restore that
> contains the reader's position). Restore advisories (not seen by a reader that was stopped during the restore).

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
- **Cost.** Per fetch, empty fetches included: two `StreamInfo` (one with deleted details), one leader read of the
  message at `F.seq` and one leader `next_by_subj` read (about one round per fetch wait while idle). Deleted details
  grow with the stream's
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
| Quiet subject on a multi-subject `MaxAge` stream, while running (resets included) | `F` advances to `A.LastSeq` while the subject has nothing undelivered; no `truncated`, no `unverifiable` | `TestRead_QuietSubject_NoFalseTruncation`, `TestRead_QuietSubject_ResetsAndRestarts` |
| Whole stream ages out empty, then a message is published, while running | clause (c) of check 3: no stop; a new message that ages out before it is fetched: `truncated` | `TestRead_StreamAgedOutEmptyThenPublish` (both versions, both storage types) |
| Never-written stream (memory or file) at Open | valid (check 2's second exemption) | `TestOpen_NeverWrittenStream` |
| Quiet subject longer than `MaxAge`, restart | `nats.position.unverifiable` (and possibly `truncated` above `F`); one-shot `acceptFrontier` token naming `T` and the exact missing set | `TestOpen_QuietSubjectAgedOut`, `TestOpen_AcceptFrontier` |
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
| Restore that destroys subject messages the source has not fetched (snapshot contains `F`), while stopped **or running** | **not detected**: those messages are lost without an error (see Known undetectable case); while running, advisory hardening (pending) may turn it into `nats.stream.admin_event` | `TestOpen_RestoreAfterFrontier_ExpectedFailure`, `TestRead_RestoreAfterFrontier_ExpectedFailure` (expected failures, assert the silent loss) |
| A subject message deleted, published, or published-and-deleted (subject last message) between `verify`'s server reads | `truncated`, or `F` stays below the undelivered message (`next_by_subj`) | `TestRead_AdvanceRace_{DeleteBetweenCalls,PublishBetweenCalls,SubjectLastDeleted}`, on 2.9.25 and 2.10.20, file and memory storage |
| Removal hidden from `deleted` (2.9.25 memory storage, tail delete) | consistency check: `nats.stream.state_inconsistent` | `TestRead_HiddenTailDelete` |
| Restore between `A` and `B` within one `verify` | `B.LastSeq ≥ A.LastSeq` or `Created`: `nats.stream.recreated` | `TestRead_RestoreBetweenReads` |
| Lagging R3 follower answering a direct get | not possible: `n` (`next_by_subj`) and the message at `F` are leader reads | `TestRead_LeaderStepdown` (R3, `AllowDirect`) |
| Restore, delete or create advisory for the stream while running (hardening, pending decision; at most once, never a guarantee) | `nats.stream.admin_event` | `TestRead_AdvisoryRestore_FailsClosed`, `TestRead_AdvisoryDeleted_FailsClosed`, `TestOpen_AdvisorySubscribedBeforeVerify`, `TestRead_AdvisoryReconnectLogsGap`, `TestRead_AdvisoryPermissionDenied` |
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
`nats.stream.admin_event` (if the advisory hardening is adopted), `nats.stream.state_inconsistent`,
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
- **A restore that destroys subject messages the source has not fetched**, while stopped or running. Not detected
  (Known undetectable case). Expected-failure tests, pending DeVaris's decision; advisory hardening proposed.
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
  - `verify`/`advance` against live 2.9.25 and 2.10.20 servers, file and memory storage, not against a model.
    Generated histories mix subjects, deliveries, age-out, interior deletes, both empty-stream shapes, restores and
    recreates. Each operation is applied to the server between `verify`'s reads.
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
| Review probe @ 1273e2c: after the subject's newest message is deleted, `last_by_subj` returns `404` (`err_code 10037`) while older subject messages exist; `next_by_subj` from `ref + 1` returns the next one. Stress run: `last_by_subj` lets `F` pass a live message; `next_by_subj` 0 violations | yes | yes |
| Review probe @ 1273e2c: on memory storage a deleted tail message does not appear in `deleted` (`first=1 last=4 msgs=3`) | 2.10.20: appears | 2.9.25: **hidden** |
| Review probe @ 1273e2c: restore, `stream rm`, create emit `STREAM.RESTORE_CREATE/CREATED/RESTORE_COMPLETE/DELETED/CREATED` advisories; purge and message delete only the API audit; age-out nothing | yes | yes |
| Review probe @ d02df0f: the last message for `foo.a`, `foo.*`, `foo.>` and `foo.*.c` is the newest message of any matching subject (`STREAM.MSG.GET last_by_subj` and `DIRECT.GET`, `AllowDirect` off and on); an unmatched filter returns `err_code=10037` | yes | yes |
| Review probes @ d02df0f: both orders of separate `StreamInfo` and last-message reads lose a message under an injected delete or publish (the reason for the ordered three-read `verify`) | yes | yes |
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
4. **A restore that destroys messages the source has not fetched** (while stopped or running) is a known silent
   path. See Known undetectable case. No fail-closed interim exists. The decision is among the listed options. The
   reviewer recommends written acceptance (4), with both expected-failure tests in the suite, the upstream request
   filed and linked, and the advisory detection (1) as hardening.
5. **Advisory hardening**: adopt or not. If adopted, decide whether a missing advisory permission fails closed or
   only disables the hardening.

## Addendum (2026-12-03): review of the implementation (#218)

This section changes the design. The sections above are kept as they were approved; where they disagree with
this section, this section holds.

### Mirrored and sourced streams are refused

The failure-mode row "Reading a mirror or sourced stream whose origin is purged or recreated" expected the mirror
never to move backwards. The review of #218 (issuecomment-7395078248) verified otherwise on NATS 2.9.25 and 2.10.20
with file storage: origin `O` holds `old1..old5`, mirror `M` holds all five; `O` is deleted, created again and gets
`new1..new7`; `M` then holds `old1..old5, new6, new7` with `first=1 last=7`, `Created` unchanged, no deleted
sequences and mirror lag 0. `new1..new5` are dropped because they reuse sequences `M` already holds. `M`'s own
history is consistent, so no check on `M` can see the loss.

Decision: `checkStreamConfig` refuses any stream whose configuration has `mirror` or `sources`, with
`nats.stream.mirror_unsupported`, before anything is read (guard `mirror-refused`, test `TestOpen_MirrorRefused`).
Sourced streams are refused on the same grounds: a source also tracks the origin by sequence, and
`TestCopy_OriginRecreatedDropsMessages` records what each server does to a mirror and to a sourcing stream after
the origin is recreated. The fail-closed interim the reviewer offered (read the origin's `Created` on every verify)
was not taken: it needs read access to the origin, adds a round trip per fetch, and an origin in another account
or domain cannot be read at all.

Consequences: the `retention_unsupported` fix text for interest streams no longer suggests reading a mirror; it
says to publish the subject to a limits stream as well and read that. The README, the error-code table and the
runbook say the same. The supported-streams list gains "no mirrors and no sourced streams".

### Fetch batch

The fetch batch becomes the `fetchBatchSize` setting, default 1000 (was a constant 100). `verify` runs once per
fetch and costs four round trips whatever the batch size; the proof does not depend on the batch size, because
`verify` covers every message of a fetch before any of them is returned. After a fetch that returned a full batch, the
next fetch does not wait to fill its batch (it takes what the consumer has now); this changes only how long a fetch
waits, not what `verify` checks. The check order is unchanged. The benchmark (`docs/benchmarks/verify-overhead.md`) now
builds the same records in its baseline as the source does, so it measures `verify` alone.

### Reader

On a reset the ordered reader deletes the consumer it drops (best effort) instead of leaving it to the 5-minute
inactive threshold, so repeated gaps do not pile up consumers.

### Property test

The generator now also produces subject purges with keep, full purges, stream recreates, and snapshots and
restores (file storage only: memory streams cannot be snapshotted, "snapshot failed: no impl", and a file snapshot
cannot be restored as a memory stream). Each history gets one of these early, forced (random ones alone were
reached by none of the 24 CI histories, which all stopped first). Added properties: a sentinel published after every restart and at the end
of each history must be returned (or the source must stop), which catches a skipped tail; and after a recreate, or a
restore to a snapshot older than a record the run returned, the source must stop before returning another record.
Messages a restore destroys before the source returned them are the accepted restore residual and are dropped
from the oracle. Every third history is calm: publishes, reads and restarts only, no limit on messages, and an injector that
only publishes. A calm history must run to the end with no stop, and the test fails when no history on a target
reaches its end sentinel, so the no-stop path cannot drop out of coverage unnoticed.

### Memory-storage server restart

A server restart loses memory streams. `TestRead_ServerRestart` now runs on memory targets too and requires a
coded stop (`stream_not_found` or `recreated`).

## Related

- #211 (SDK v0.18.1 migration), #212, #213, #216 (superseded), #214 (reconnect handler: obsolete with the ordered
  consumer, which reconnects itself), #215 (interest-retention loss: resolved by refusing interest retention)
- [Conduit `CLAUDE.md`](https://github.com/ConduitIO/conduit/blob/main/CLAUDE.md), data integrity invariants
  1–7; [Conduit #3503](https://github.com/ConduitIO/conduit/pull/3503) (v0.23 catalog plan)
