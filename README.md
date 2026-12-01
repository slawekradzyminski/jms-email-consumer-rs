# jms-email-consumer-rs

The email consumer of the Awesome Testing shop. It reads the emails the backend and
notification-service put on the Artemis queue `email` (over AMQP 1.0) and delivers them over SMTP
(Mailpit in every stack), with actuator health and Prometheus metrics on port 4002.

Image: `slawekradzyminski/consumer-rs` (distroless, about 57 MiB, a few MiB of memory).

```bash
cargo run                     # next to a local Artemis (:61616) and an SMTP server (SPRING_MAIL_HOST/PORT)
cargo test --locked           # needs Docker (disposable Artemis) or TEST_BROKER_URL
docker build -t jms-email-consumer-rs:local .
scripts/container-smoke.sh jms-email-consumer-rs:local
```

## Configuration

The `SPRING_*` names are kept for compatibility with existing Compose deployments.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SPRING_ACTIVEMQ_BROKER_URL` | `tcp://activemq:61616` | Broker URL (`tcp://`, `nio://`, `amqp://`, or `failover:(...)`, first URI used) |
| `SPRING_ACTIVEMQ_USER` / `SPRING_ACTIVEMQ_PASSWORD` | `admin` / `admin` | Broker credentials (SASL PLAIN) |
| `ACTIVEMQ_DESTINATION` | `email` | The queue to read |
| `SPRING_MAIL_HOST` / `SPRING_MAIL_PORT` | `mailhog` / `1025` | SMTP server (plain, no authentication) |
| `EMAIL_FROM` | `awesome@testing.com` | Sender of every email |
| `SERVER_PORT` | `4002` | Actuator port |
| `LOGGING_STRUCTURED_FORMAT_CONSOLE` | unset | `ecs` for one ECS JSON object per log line |
| `RUST_LOG` | `info` | Log filter |

Command-line arguments other than `healthcheck` are ignored (older Compose files pass `-Xmx64m`).
An invalid `EMAIL_FROM`, port or broker URL stops the process at startup.

## Behaviour

- One message at a time, in queue order. The body is the backend's JSON `EmailDto`; the
  `_awesome_` property must be `EmailDTO`, `com.awesome.testing.dto.email.EmailDTO` or
  `com.awesome.testing.dto.email.EmailDto`.
- The email goes out as text/plain UTF-8 from `EMAIL_FROM`, with the producer's subject (no
  `Subject` header when it is null) and text unchanged; every line ends with CRLF. `template` is
  metadata for the log line `Sent <TEMPLATE> email to <to>`; unknown names count as `GENERIC`.
- Binding is lenient: unknown fields are ignored, scalars in text fields are taken as text, and
  an object or array where text is expected fails the message.
- A message that cannot be delivered (no or unknown type id, a body that is not an `EmailDto`, no
  recipient or text, an SMTP failure) is delivered again after one second, seven times in all, and
  then moves to the broker's dead-letter queue `DLQ` with its body and properties. Each failed
  attempt logs one WARN line; the move to `DLQ` logs one ERROR line.
- A lost broker connection is retried every five seconds.

## Operations

- `GET /actuator/health`: `UP` (200) while the listener is attached to its queue and the SMTP
  server answers within five seconds, otherwise `DOWN` (503). `/actuator/health/liveness` and
  `/readiness` report the process only.
- `GET /actuator/prometheus`: `application_ready_time_seconds`, `application_started_time_seconds`,
  `process_start_time_seconds`, `process_uptime_seconds`, `consumer_broker_connected`,
  `consumer_emails_sent_total{template}`, `consumer_email_attempts_failed_total`,
  `consumer_emails_dead_lettered_total`.
- The image has no shell: Compose healthchecks run `["CMD", "/jms-email-consumer-rs", "healthcheck"]`
  (the image declares the same `HEALTHCHECK`).
- Releases: bump `version` in `Cargo.toml`, merge to `master`, push the tag `vX.Y.Z`. The publish
  workflow runs CI, builds amd64 and arm64 natively and pushes one manifest as `X.Y.Z` and `latest`
  (needs the `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` repository secrets).
