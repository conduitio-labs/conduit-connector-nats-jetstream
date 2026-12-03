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

### Receiving messages

The connector creates a durable NATS consumer which means it's able to read messages that were written to a NATS stream before the connector was created, unless configured otherwise. The `deliverPolicy` configuration parameter allows you to control this behavior.

- If the `deliverPolicy` is equal to `new` the connector will only consume messages which were created after the connector started.
- If the `deliverPolicy` is equal to `all` the connector will consume all messages in a stream.

The connector allows you to configure a size of a pending message buffer. If your NATS server has hundreds of thousands of messages and a high frequency of their writing, it's highly recommended to set the `bufferSize` parameter high enough (`65536` or more, depending on how much RAM you have). Otherwise, you risk getting a [slow consumers](https://docs.nats.io/running-a-nats-service/nats_admin/slow_consumers) problem.

### Position handling

Each record's position holds the stream sequence of its message, the creation time of the stream and the timestamp of the message:

```json
{"v":2,"stream_seq":42,"stream_created":"2026-12-03T10:00:00.123456789Z","msg_time":"2026-12-03T11:00:00.000000001Z"}
```

On restart the source resumes at the message after the last acknowledged one (`DeliverByStartSequence` at `stream_seq + 1`). Delivery is at-least-once: records that were read but not acknowledged before a stop are delivered again, in stream order.

The source reads the stream named by `stream` and fails at start if `subject` does not belong to it.

### Upgrading from v0.3.x

Connector v0.3.x and earlier wrote positions as `{"opt_seq":N}`. That number is a consumer sequence, not a stream sequence: it grows with every redelivery and restarts for every consumer, so resuming from it could skip records. These positions cannot be converted. A pipeline that ran v0.3.x stops at start with `nats.position.legacy` until you choose what to do with `legacyPosition`:

- `fail` (default): stop with `nats.position.legacy`.
- `replay`: re-read the stream from its first message. Records already delivered are delivered again. If retention has already removed the start of the stream (its first sequence is above 1), the source stops with `nats.position.legacy_history_gone`: messages removed by retention cannot be replayed, and the old position cannot tell whether they were read.
- `replayRetained`: re-read from the first message still in the stream, accepting that messages already removed by retention are not delivered. The source logs the stream's first sequence when it starts.

Alternatively, reset the pipeline's position and choose `deliverPolicy`.

Do not downgrade to v0.3.x after a pipeline has written v2 positions: v0.3.x cannot read them and would start from `deliverPolicy`.

### Durable consumer

The source reads through a durable JetStream consumer. Its name starts with the `durable` setting, by default derived from the connector ID (`conduit-<connector id>-<hash>`), followed by a suffix that is new on every start (`<durable>-<8 hex>`).

- **Every start resumes from the position Conduit stored**, never from an earlier consumer's state. The source creates a new consumer that starts after the stored position (or by `deliverPolicy` when there is none), reads in stream order, and only then deletes the consumers of earlier runs. After a crash or `kill -9`, records the killed run read but never acknowledged are delivered again, in order, before newer ones.
- **Stop**: the consumer is kept. It holds the stream's interest while the pipeline is stopped, so an `interest`-retention stream keeps the messages published meanwhile. Records read and not acknowledged are nak'd on a clean stop; after a crash the server holds them until their ack wait (30s by default) expires, which no longer affects what is delivered, because the next start uses a new consumer.
- **Unlimited redeliveries**: the source creates its consumers with `MaxDeliver` unlimited, so a message is never dropped after repeated naks.
- **Ownership**: the source marks its consumers with metadata (`io.conduit.owner`, `io.conduit.consumer_base`). It never reads from, shares or deletes a consumer without that marker. If the stream has a consumer named `durable` or `durable-…` without it, the source stops with `nats.consumer.foreign`.
- **Two pipelines with the same pipeline ID and durable name** (for example two Conduit instances provisioning the same pipeline against one NATS, as in a blue/green deployment): they do not share a consumer. A source that starts while the other is waiting for messages stops with `nats.consumer.in_use`; otherwise the one that starts later takes over, and the other stops with `nats.consumer.deleted`. Give each deployment its own `durable` if both must run.
- **Connector deleted**: Conduit calls the connector's delete hook, and the source deletes its consumers.
- **Configuration changed** to another stream, durable name or server: the source deletes the consumers of the previous configuration.
- **Pipelines from earlier versions**: those deleted their consumer on stop, so on the first start after the upgrade there is no consumer and the source resumes from the position, with all the checks under [Error codes](#error-codes). On an `interest` stream, messages published while the old version was stopped were discarded; the source stops with `nats.stream.truncated` (or `nats.position.unverifiable`).
- **Outside Conduit** (no connector ID and no `durable`): the name is generated for the run and the consumer is deleted on stop.

#### Cleaning up consumers left behind

A kept consumer is deleted only when Conduit deletes or reconfigures the connector, or at the next start of the same pipeline. If a pipeline is removed some other way (Conduit's state deleted, the Conduit instance removed, a pipeline config file deleted without Conduit running), its consumer stays on the server. On an `interest` stream it keeps every message it has not acked, so the stream grows until the consumer is removed. Find and delete such consumers with the NATS CLI:

```sh
nats consumer ls <stream>               # default names start with conduit-
nats consumer rm <stream> <consumer>
```

Delete a consumer only when no pipeline uses it: a running or stopped pipeline resumes from it.

### Error codes

Errors returned when the source starts carry a stable code at the start of the message. The source checks the stream against the position at every start and stops, rather than continue, when it cannot tell that no record would be skipped.

| code | meaning | what to do |
| --- | --- | --- |
| `nats.position.legacy` | The position was written by v0.3.x or earlier and `legacyPosition` is `fail`. | Set `legacyPosition` (see [Upgrading from v0.3.x](#upgrading-from-v03x)) or reset the position. |
| `nats.position.legacy_history_gone` | `legacyPosition` is `replay`, but retention has removed the first messages of the stream. | Set `legacyPosition` to `replayRetained` if losing the removed messages is acceptable, or reset the position. |
| `allowStreamGap`           | Start even when messages after the position were removed from the stream (purged or aged out) before they were read. Those messages are not delivered. See `nats.stream.truncated` under [Error codes](#error-codes). | false    | `false`                            |
| `allowUnverifiedPosition`  | Start even when the message at the position no longer exists (removed by retention, a work-queue stream or a delete), so the stream cannot be verified to be the one the position was read from. If the stream was restored from a backup, records may be skipped. See `nats.position.unverifiable` under [Error codes](#error-codes). | false    | `false`                            |
| `nats.position.unverifiable` | The message at the position's sequence no longer exists (removed by retention, a work-queue stream or a delete), so the source cannot verify that the stream is the one the position was read from. A stream restored from a backup looks the same, and resuming it could skip records. | If the stream was not replaced or restored since the pipeline stopped, set `allowUnverifiedPosition` to `true`. Work-queue streams remove every acked message, so they always need it. Otherwise find out whether records were lost and reset the pipeline position. |
| `nats.consumer.foreign` | A consumer whose name matches the durable name was not created by this connector for it. | Use another `durable`, or delete that consumer if no application uses it. |
| `nats.consumer.in_use` | Another source is reading through this durable name's consumer (two pipelines with the same pipeline ID and durable name). | Stop the other pipeline, or give one of them another `durable`. |
| `nats.consumer.deleted` | The consumer was deleted while the source was running, usually because another pipeline with the same pipeline ID and durable name started. | Check for a second deployment of the pipeline; the source resumes from its position at the next start. |
| `nats.stream.recreated` | The stream is not the one the position was read from: it was deleted and created again (new creation time), it ends before the position, or the message at the position's sequence is a different message (a restore from a backup that reuses sequences). Resuming would skip records. | Find out whether records were lost (for example whether a restore dropped messages that were never read), then reset the pipeline position. |
| `nats.stream.truncated` | Messages after the position were removed (purged, aged out by the stream's limits, or discarded by interest retention) before the source read them. | Find out whether records were lost. On a stream with several subjects, the removed messages may all belong to other subjects while this subject was idle: then set `allowStreamGap` to `true` to start at the first message left, or reset the pipeline position. If the message at the position was removed too, the source also needs `allowUnverifiedPosition`. |
| `nats.position.version` | The position has a format version this connector does not know (written by a newer version). | Upgrade the connector to the version that wrote it. |
| `nats.position.invalid` | The position cannot be parsed. | Reset the pipeline position. |

### Configuration

The config passed to Configure can contain the following fields.

| name                       | description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | required | default                            |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ---------------------------------- |
| `urls`                     | A list of connection URLs joined by comma. Must be a valid URLs.<br />Examples:<br />`nats://127.0.0.1:1222`<br />`nats://127.0.0.1:1222,nats://127.0.0.1:1223`<br />`nats://myname:password@127.0.0.1:4222`<br />`nats://mytoken@127.0.0.1:4222`                                                                                                                                                                                                                                                                                                                                                                | **true** |                                    |
| `subject`                  | A name of a subject from which the connector should read. It is possible to specify a name of a subject that belongs to a stream, but not the one you specified, the connector in this case will handle messages properly.                                                                                                                                                                                                                                                                                                                                                                                       | **true** |                                    |
| `stream`                  | Streams are 'message stores', each stream defines how messages are stored. Streams consume normal NATS subjects, any message published on those subjects will be captured in the defined storage system.                                                                                                                                                                                                                                                                                                                                                                                       | **true** (source) |                                    |
| `durable`                  | The name of the durable consumer the source reads through. It is kept across stops and deleted when the connector is deleted; see [Durable consumer](#durable-consumer). | false    | `conduit-<connector id>-<hash>`    |
| `connectionName`           | Optional connection name which will come in handy when it comes to monitoring                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | false    | `conduit-connection-<random_uuid>` |
| `nkeyPath`                 | A path pointed to a [NKey](https://docs.nats.io/using-nats/developer/connecting/nkey) pair. Must be a valid file path. Required if your NATS server is using NKey authentication.                                                                                                                                                                                                                                                                                                                                                                                                                                | false    |                                    |
| `credentialsFilePath`      | A path pointed to a [credentials file](https://docs.nats.io/using-nats/developer/connecting/creds). Must be a valid file path. Required if your NATS server is using file credentials authentication.                                                                                                                                                                                                                                                                                                                                                                                                            | false    |                                    |
| `tls.clientCertPath`       | A path pointed to a TLS client certificate, must be present if `tls.clientPrivateKeyPath` field is also present. Must be a valid file path. Required if your NATS server is using TLS.                                                                                                                                                                                                                                                                                                                                                                                                                           | false    |                                    |
| `tls.clientPrivateKeyPath` | A path pointed to a TLS client private key, must be present if `tls.clientCertPath` field is also present. Must be a valid file path. Required if your NATS server is using TLS.                                                                                                                                                                                                                                                                                                                                                                                                                                 | false    |                                    |
| `tls.rootCACertPath`       | A path pointed to a TLS root certificate, provide if you want to verify server’s identity. Must be a valid file path                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | false    |                                    |
| `maxReconnects`            | Sets the number of NATS server reconnect attempts that will be tried before giving up. If negative, then it will never give up trying to reconnect.                                                                                                                                                                                                                                                                                                                                                                                                                                                              | false    | `5`                                |
| `reconnectWait`            | Sets the time to backoff after attempting a reconnect to a NATS server that the connector was already connected to previously.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | false    | `5s`                               |
| `bufferSize`               | A buffer size for consumed messages. It must be set to avoid the [slow consumers](https://docs.nats.io/running-a-nats-service/nats_admin/slow_consumers) problem. Minimum allowed value is `64`                                                                                                                                                                                                                                                                                                                                                                                                                  | false    | `1024`                             |
| `deliverSubject`           | Specifies the JetStream consumer deliver subject.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | false    | `<durable>.conduit`                |
| `deliverPolicy`            | Defines where in the stream the connector should start receiving messages. Allowed values are `new` and `all`.<br /><br />-`all` - The connector will start receiving from the earliest available message.<br />-`new` - When first consuming messages, the connector will only start receiving messages that were created after the consumer was created.<br /><br />If the connector starts with non-zero position, the deliver policy will be [DeliverByStartSequence](https://docs.nats.io/nats-concepts/jetstream/consumers#deliverbystartsequence) and the connector will read messages from that position | false    | `all`                              |
| `ackPolicy`                | Defines how messages should be acknowledged.<br />Allowed values are `explicit`, `all` and `none`<br /><br />- `explicit` - each individual message must be acknowledged<br />- `all` - if the connector receives a series of messages, it only has to ack the last one it received<br />- `none` - the connector doesn’t have to ack any messages                                                                                                                                                                                                                                                               | false    | `explicit`                         |
| `legacyPosition`           | What to do when resuming from a position written by v0.3.x or earlier (`{"opt_seq":N}`). Allowed values are `fail`, `replay` and `replayRetained`. See [Upgrading from v0.3.x](#upgrading-from-v03x). | false    | `fail`                             |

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
