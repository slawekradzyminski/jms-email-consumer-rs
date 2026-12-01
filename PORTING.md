# Porting notes

Ported from `jms-email-consumer` at `v3.6.0` (`slawekradzyminski/consumer:3.6.0`, GraalVM native
image). The Java consumer is about 100 lines of Spring Boot: a `@JmsListener` on the `email` queue
with Jackson's message converter, a `JavaMailSender` and the actuator.

## Contract kept

| What | Java 3.6.0 | Rust |
| --- | --- | --- |
| Queue | `ACTIVEMQ_DESTINATION`, default `email`, anycast | the same address, read over AMQP 1.0 with the `queue` capability |
| Broker | `OpenWire` to `SPRING_ACTIVEMQ_BROKER_URL` (`tcp://activemq:61616`) | AMQP 1.0 to the same host and port (Artemis's default acceptor speaks both) |
| Type ids (`_awesome_`) | `EmailDTO`, `com.awesome.testing.dto.email.EmailDTO`, `com.awesome.testing.dto.email.EmailDto` | the same three; anything else fails the message |
| Binding | Jackson 3: unknown fields ignored, scalars coerced to text, objects/arrays in text fields fail, `properties` a string map | the same rules (`src/email.rs`) |
| Templates | metadata for the log; unknown names → `GENERIC` | the same; the backend renders every subject and body |
| Email | `SimpleMailMessage`: `From` `EMAIL_FROM`, `To`, `Subject` (absent when null), text/plain UTF-8 | the same headers; lettre picks 7bit, quoted-printable or base64 as JavaMail did |
| No recipient, invalid or several addresses, no text | the send throws | the attempt fails |
| Failed attempt | transacted session rollback; the `OpenWire` client redelivers after 1 s, 7 deliveries, then the broker's `DLQ` | the same: `modified{delivery-failed}` after a 1 s pause, `rejected` on the 7th delivery (Artemis dead-letters it to `DLQ`) |
| Order | one consumer, one message at a time | the same (link credit 1) |
| Broker loss | reconnect every 5 s | the same |
| Port | 4002 (`SERVER_PORT`) | the same |
| `/actuator/health` | `{"groups":["liveness","readiness"],"status":"UP"}`; 503 `DOWN` when the broker or SMTP is unreachable | the same body; `DOWN` while the listener is detached or SMTP does not answer within 5 s |
| `/actuator/prometheus` | Micrometer: `application_ready_time_seconds` and JVM/Tomcat metrics | the application and process timings by the same names, plus the consumer's own counters |
| Logs | `Sent <TEMPLATE> email to <to>`; Spring console layout or ECS (`LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs`) | the same line and both layouts |

All of this was checked side by side against the Java image on one Artemis and one Mailpit with
21 edge-case messages (missing/unknown type ids, unknown fields, coerced scalars, null and
structured fields, display-name and invalid recipients, two recipients, non-ASCII, a 1,100-char
line, `null` and array bodies): both delivered the same 13 emails with the same subjects,
recipients and text and dead-lettered the same 12 messages after 7 deliveries each.

## Deliberate differences

- **Health.** Java's mail health check waited without a timeout (39 s when Mailpit was stopped)
  and its JMS check opened a new broker connection per probe. Rust reports the listener's own
  attachment (so a listener that cannot attach is `DOWN` even while the broker answers) and gives
  SMTP 5 s.
- **Actuator surface.** Only `health` (with the probe groups), `prometheus` and the discovery page
  exist. The Java image exposed every endpoint (`env`, `beans`, `configprops`, `heapdump`-style
  internals); nothing in the stacks reads them. Unknown paths answer Spring's 404 body.
- **Metrics.** No JVM, Tomcat or executor series. New: `consumer_broker_connected`,
  `consumer_emails_sent_total{template}`, `consumer_email_attempts_failed_total`,
  `consumer_emails_dead_lettered_total`.
- **Startup checks.** An invalid `EMAIL_FROM`, port or broker URL stops the process at startup;
  Java started and then failed every message.
- **Logs.** Failed attempts log one WARN line per attempt (`Email delivery n of 7 failed,
  redelivering in 1 s: <cause>`) and one ERROR line when the message moves to `DLQ`, instead of
  Spring's stack traces. The startup line is `Started consumer in <s> seconds: ...`.
- **Line breaks.** Rust ends every line of the text with CRLF. JavaMail did too, except that a
  quoted-printable text ending in `\n` kept that last line break as a bare LF.
- **Healthcheck.** The image declares a `HEALTHCHECK` (`/jms-email-consumer-rs healthcheck`); the
  distroless Java image had none.
