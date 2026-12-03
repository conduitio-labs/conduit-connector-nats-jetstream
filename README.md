# Conduit Connector NATS JetStream

### General

The [NATS](https://nats.io/) JetStream connector is one of [Conduit](https://github.com/ConduitIO/conduit) plugins. It provides both, a source and a destination NATS JetStream connector.

### Prerequisites

- [Go](https://go.dev/) 1.21
- (optional) [golangci-lint](https://github.com/golangci/golangci-lint) 1.52.2
- [NATS](https://nats.io/download/) 2.8.4
- [Docker](https://www.docker.com/) and [docker-compose](https://docs.docker.com/compose/).

### How to build it

Run `make`.

### Testing

Run `make test` to run all the unit and integration tests, which require Docker and Docker Compose to be installed and running. The command will handle starting and stopping docker containers for you.

## Source

### Connection and authentication

If your NATS server has a configured authentication you can pass an authentication details in the connection URL. For example, for a token authentication the url will look like: `nats://mytoken@127.0.0.1:4222`, and for a username/password authentication: `nats://username:password@127.0.0.1:4222`. But if your server is using [NKey](https://docs.nats.io/using-nats/developer/connecting/nkey) or [Credentials file](https://docs.nats.io/using-nats/developer/connecting/creds) for authentication you must configure them via separate [configuration](#configuration) parameters.

### Supported streams and servers

- **NATS server 2.9.0 or newer.** Older servers are refused with `nats.server_unsupported`.
- **Limits retention only.** Interest and work-queue streams are refused with `nats.stream.retention_unsupported`.
  To read such data, publish the subject to a limits-retention stream as well and read that stream.
- **No mirrors and no sourced streams.** A stream with `mirror` or `sources` is refused with
  `nats.stream.mirror_unsupported`. When the origin stream is deleted and created again, the copy silently drops the
  origin's new messages whose sequences it already holds, and nothing in the copy shows the gap (verified on NATS
  2.9.25 and 2.10.20). Read the stream the messages are published to.
- **No per-subject limits that discard old messages** (`max_msgs_per_subject` without `discard_new_per_subject`):
  such a stream drops older unread messages of the subject. Refused with
  `nats.stream.per_subject_limits_unsupported`.
- The configured `subject` must be stored by the `stream` (`nats.stream.subject_not_bound`).

### How the source reads

The source keeps no consumer on the server. On every start it creates an ephemeral ordered consumer at the
sequence after the position Conduit stored, so a restart (including after a crash or `kill -9`) delivers every
record after that position again, in stream order: duplicates are possible, skips are not. Acknowledgements are
not sent to NATS: on a limits stream they remove nothing, and Conduit's stored position is the only state.

Before returning any record, and on every fetch even when nothing arrived, the source proves that the stream is
still the history it read and that no message of the subject above its verified frontier was removed before it
was read. If it cannot prove that, it stops with one of the codes below instead of continuing. The design is in
[docs/design-documents/20261203-source-limits-retention-redesign.md](docs/design-documents/20261203-source-limits-retention-redesign.md).

### Position handling

A position looks like this:

```json
{"opt_seq":"v2","v":2,"subject":"orders.a","stream_seq":42,"stream_created":"…","msg_time":"…",
 "frontier_seq":97,"frontier_time":"…"}
```

`opt_seq: "v2"` makes connector v0.3.x refuse the position, so a rollback to v0.3.x fails closed instead of
skipping records (see [Upgrading from v0.3.x](#upgrading-from-v03x)).

### Configuration

| name | description | required | default |
| --- | --- | --- | --- |
| `urls` | Connection URLs, joined by commas, for example `nats://127.0.0.1:4222`. | **true** | |
| `stream` | The stream to read. It must use limits retention. | **true** | |
| `subject` | The subject (wildcards allowed) to read from the stream. | **true** | |
| `fetchBatchSize` | Most messages one fetch returns. The source runs its checks once per fetch (four server round trips), so a larger batch costs less per record; it does not change what is checked. See [docs/benchmarks/verify-overhead.md](docs/benchmarks/verify-overhead.md). | false | `1000` |
| `deliverPolicy` | Where a pipeline without a position starts: `all` (the stream's first message) or `new` (only messages published after it starts). | false | `all` |
| `acceptFrontier` | One-shot acceptance token printed by a `nats.position.unverifiable` or `nats.stream.truncated` error. See [Accepting a stopped state](#accepting-a-stopped-state-acceptfrontier). | false | |
| `legacyPosition` | What to do with a v0.3.x position that cannot be converted: `fail`, `replay` or `replayRetained`. See [Upgrading from v0.3.x](#upgrading-from-v03x). | false | `fail` |
| `connectionName` | Connection name, for monitoring. | false | the connector ID |
| `nkeyPath` | Path to an [NKey](https://docs.nats.io/using-nats/developer/connecting/nkey) seed file. | false | |
| `credentialsFilePath` | Path to a [credentials file](https://docs.nats.io/using-nats/developer/connecting/creds). | false | |
| `tls.clientCertPath`, `tls.clientPrivateKeyPath`, `tls.rootCACertPath` | TLS client certificate, key and root CA. | false | |
| `maxReconnects` | Reconnect attempts before giving up (negative: never give up). | false | `5` |
| `reconnectWait` | Wait between reconnect attempts. | false | `5s` |
| `durable` | **Deprecated.** Used only to find the consumer connector v0.3.x left under this name, to convert a v0.3.x position exactly. | false | |
| `ackPolicy` | **Deprecated.** Only `explicit` is accepted; other values are refused with `nats.config.unsupported`. | false | `explicit` |
| `deliverSubject`, `bufferSize` | **Deprecated and ignored.** | false | |

### Error codes

| code | meaning | what to do |
| --- | --- | --- |
| `nats.server_unsupported` | The server is older than 2.9.0. | Upgrade the server. |
| `nats.stream.not_found` | The stream does not exist (deleted). | Check whether records were lost; reset the pipeline position. |
| `nats.stream.retention_unsupported` | Interest or work-queue retention, or retention changed while running (records may be missing). | See [Supported streams](#supported-streams-and-servers). |
| `nats.stream.per_subject_limits_unsupported` | The stream drops older messages per subject. | Read a stream without per-subject limits. |
| `nats.stream.mirror_unsupported` | The stream is a mirror or sources from other streams; such a copy can drop messages without a trace. | Read the stream the messages are published to. |
| `nats.stream.subject_not_bound` | The stream does not store the subject. | Fix `subject` or the stream's subjects. |
| `nats.stream.recreated` | The stream is not the history the source read: recreated, or restored from an older snapshot. **No token can accept this.** | Check whether records were lost; reset the pipeline position. |
| `nats.stream.truncated` | Sequences above the verified frontier were removed before they were read (age-out, purge, delete). They may be messages of the subject; an operator's delete of another subject also shows here. | Check whether records were lost; accept exactly this state with the printed token, or reset the position. |
| `nats.position.unverifiable` | The message at the verified frontier is gone and nothing proves the stream is the same history. Common after the subject was quiet for longer than `MaxAge` while the pipeline was stopped. | See [Accepting a stopped state](#accepting-a-stopped-state-acceptfrontier). |
| `nats.stream.state_inconsistent` | The server reports a state in which a removal is not visible (NATS 2.9 memory storage hides deleted tail messages). | Use file storage or a newer server. |
| `nats.stream.admin_event` | A stream deleted, created or restored advisory arrived while reading. | Check whether records were lost; restart. |
| `nats.position.subject_mismatch` | The position was read for another subject. | Reset the pipeline position to read the new subject. |
| `nats.position.legacy`, `nats.position.legacy_history_gone` | A v0.3.x position. | See [Upgrading from v0.3.x](#upgrading-from-v03x). |
| `nats.position.version`, `nats.position.invalid` | A position written by a newer version, or not by this connector. | Upgrade, or reset the position. |
| `nats.accept_frontier.mismatch` | The `acceptFrontier` token no longer matches the stream. | Review the new error and accept its new token. |
| `nats.permission_denied` | The user may not read the stream through the JetStream API. | Grant the permission. |
| `nats.config.unsupported` | A configuration value that is no longer supported. | Remove it. |

No fix text in this connector asks you to delete a stream, a consumer or messages.

### Accepting a stopped state (`acceptFrontier`)

On a stream with `MaxAge` (or other limits) and several subjects, a subject that stays quiet for longer than
`MaxAge` while the pipeline is **stopped** leaves nothing that proves the stream was not restored meanwhile. Every
restart after such a quiet period stops with `nats.position.unverifiable` (and possibly `nats.stream.truncated`).
This is by design (DeVaris, 2026-12-03): the source fails closed rather than trust it. A `MaxAge` longer than the
subject's longest quiet period plus your longest downtime avoids it.

The error prints a token such as `47@2026-12-03T16:01:50.853938050Z;missing=2-36`: the stream's last message and the
exact sequences missing above the frontier. To continue:

1. Check that the stream was not restored, purged or recreated while the pipeline was stopped, and whether the
   listed missing sequences could hold records you need.
2. Set `acceptFrontier` to the token exactly, and restart.
3. The token waives exactly the listed sequences on the same stream and nothing else. If anything changed since
   the error (another message aged out, a restore), the source stops again with a new token
   (`nats.accept_frontier.mismatch`) and you review again. A token never accepts `nats.stream.recreated`.
4. Once the pipeline has read past the token, remove `acceptFrontier`.

### Restore risk and restore procedure

**Known risk (accepted by DeVaris, 2026-12-03).** If you restore the stream from a snapshot that contains
everything the source has verified but lacks messages of the subject the source has not read yet, those
messages are destroyed for every reader, and the source cannot detect it: the restored stream looks like a
consistent continuation. This applies while the pipeline is stopped and while it runs. Restore and delete
advisories stop a running source with `nats.stream.admin_event` when they arrive, but advisories are delivered at
most once and are best effort, never a guarantee.

Procedure when you restore a stream a pipeline reads:

1. Stop the pipeline first.
2. Before restoring, note the pipeline's position and the stream's last sequence; after restoring, compare them:
   messages above the snapshot's last sequence were destroyed by the restore.
3. If those messages mattered, re-publish them from their source, or reset the pipeline position to read the
   restored stream from a point you choose.
4. Start the pipeline. If it stops with `nats.stream.recreated` or `nats.position.unverifiable`, follow the codes
   above.

The runbook in [docs/runbook.md](docs/runbook.md) has the same procedures in symptom → diagnosis → remediation form.

### Upgrading from v0.3.x

v0.3.x positions are `{"opt_seq":N}`, a consumer sequence that cannot in general be turned into a stream sequence.

- If v0.3.x was killed and left its consumer under the configured `durable`, and that consumer's ack floor is
  exactly `N`, the source converts the position exactly and resumes after it. It never deletes that consumer; it
  logs that it is safe to remove if no other application uses the name.
- Otherwise `legacyPosition` decides:
  - `fail` (default): stop with `nats.position.legacy`;
  - `replay`: re-read the stream from its first message (duplicates); stops with
    `nats.position.legacy_history_gone` if retention already removed the start of the stream;
  - `replayRetained`: re-read from the first message still in the stream, accepting that removed messages are
    not delivered.

**Rollback.** v0.3.x cannot read positions written by this version (`opt_seq` is `"v2"`), so a rolled-back
pipeline stops with `parse position` instead of skipping records. Reset its position before rolling back.

## Destination

### Sending messages

The connector currently only supports synchronous message sending.

### Configuration

The config passed to Configure can contain the following fields.

| name                       | description                                                                                                                                                                                                                                       | required | default                            |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ---------------------------------- |
| `urls`                     | A list of connection URLs joined by comma. Must be a valid URLs.<br />Examples:<br />`nats://127.0.0.1:1222`<br />`nats://127.0.0.1:1222,nats://127.0.0.1:1223`<br />`nats://myname:password@127.0.0.1:4222`<br />`nats://mytoken@127.0.0.1:4222` | **true** |                                    |
| `subject`                  | A name of a subject to which the connector should write.                                                                                                                                                                                          | **true** |                                    |
| `connectionName`           | Optional connection name which will come in handy when it comes to monitoring                                                                                                                                                                     | false    | `conduit-connection-<random_uuid>` |
| `nkeyPath`                 | A path pointed to a [NKey](https://docs.nats.io/using-nats/developer/connecting/nkey) pair. Must be a valid file path. Required if your NATS server is using NKey authentication.                                                                 | false    |                                    |
| `credentialsFilePath`      | A path pointed to a [credentials file](https://docs.nats.io/using-nats/developer/connecting/creds). Must be a valid file path. Required if your NATS server is using file credentials authentication.                                             | false    |                                    |
| `tls.clientCertPath`       | A path pointed to a TLS client certificate, must be present if `tls.clientPrivateKeyPath` field is also present. Must be a valid file path. Required if your NATS server is using TLS.                                                            | false    |                                    |
| `tls.clientPrivateKeyPath` | A path pointed to a TLS client private key, must be present if `tls.clientCertPath` field is also present. Must be a valid file path. Required if your NATS server is using TLS.                                                                  | false    |                                    |
| `tls.rootCACertPath`       | A path pointed to a TLS root certificate, provide if you want to verify server’s identity. Must be a valid file path                                                                                                                              | false    |                                    |
| `maxReconnects`            | Sets the number of NATS server reconnect attempts that will be tried before giving up. If negative, then it will never give up trying to reconnect.                                                                                               | false    | `5`                                |
| `reconnectWait`            | Sets the time to backoff after attempting a reconnect to a NATS server that the connector was already connected to previously.                                                                                                                    | false    | `5s`                               |
| `retryWait`                | Sets the timeout to wait for a message to be resent, if send fails.                                                                                                                                                                               | false    | `5s`                               |
| `retryAttempts`            | Sets a numbers of attempts to send a message, if send fails.                                                                                                                                                                                      | false    | `3`                                |
