//! The queue listener. The Java consumer read the `email` queue over `OpenWire` with a transacted
//! JMS session; Artemis's default acceptor also speaks AMQP 1.0, so this port reads the same queue
//! with the same URL, user and password.
//!
//! What producers and operators observe is kept:
//! - one message at a time, in queue order;
//! - a message that cannot be delivered (no or unknown `_awesome_` type id, a body that is not an
//!   `EmailDto`, no recipient or text, an SMTP failure) is tried again after one second, seven
//!   deliveries in all (the `OpenWire` client's default redelivery policy), and then moves to the
//!   broker's dead-letter address (`DLQ`) with its body and properties;
//! - a lost broker connection is retried every five seconds.

use std::sync::Arc;
use std::time::Duration;

use fe2o3_amqp::connection::ConnectionHandle;
use fe2o3_amqp::link::delivery::Delivery;
use fe2o3_amqp::link::receiver::CreditMode;
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::session::SessionHandle;
use fe2o3_amqp::types::definitions::{self, AmqpError};
use fe2o3_amqp::types::messaging::{Body, Modified, Source};
use fe2o3_amqp::types::primitives::{Array, SimpleValue, Symbol, Value};
use fe2o3_amqp::{Connection, Receiver, Session};

use crate::config::BrokerConfig;
use crate::email::{self, DecodeError, EmailDto, TYPE_ID_PROPERTY};
use crate::mailer::{MailError, Mailer};
use crate::metrics::Metrics;

/// Deliveries of one message before it is dead-lettered (`maximumRedeliveries` 6 + 1).
pub const MAX_DELIVERIES: u32 = 7;
/// Pause before a failed message is returned for its next delivery.
pub const REDELIVERY_DELAY: Duration = Duration::from_secs(1);
/// Pause between connection attempts (Spring's listener container recovery interval).
pub const RECOVERY_INTERVAL: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Artemis sends an empty frame at least every half of this, so a silent broker is noticed.
const IDLE_TIMEOUT_MS: u32 = 30_000;

#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    #[error("timed out connecting to {0}")]
    ConnectTimeout(String),
    #[error("cannot connect to {url}: {source}")]
    Connect {
        url: String,
        source: Box<fe2o3_amqp::connection::OpenError>,
    },
    #[error("cannot open a session on {url}: {source}")]
    Session {
        url: String,
        source: Box<fe2o3_amqp::session::BeginError>,
    },
    #[error("cannot attach to queue {queue}: {source}")]
    Attach {
        queue: String,
        source: Box<fe2o3_amqp::link::ReceiverAttachError>,
    },
    #[error("receive failed: {0}")]
    Receive(#[source] Box<fe2o3_amqp::link::RecvError>),
    #[error("settlement failed: {0}")]
    Settle(#[source] Box<fe2o3_amqp::link::DispositionError>),
}

/// Why one delivery attempt failed.
#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Mail(#[from] MailError),
}

/// What happens to a message whose delivery attempt failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterFailure {
    /// Back to the queue after [`REDELIVERY_DELAY`].
    Redeliver,
    /// To the dead-letter address.
    DeadLetter,
}

/// `delivery_count` is the AMQP header's count of earlier failed deliveries.
pub fn after_failure(delivery_count: u32) -> AfterFailure {
    if delivery_count.saturating_add(1) >= MAX_DELIVERIES {
        AfterFailure::DeadLetter
    } else {
        AfterFailure::Redeliver
    }
}

/// Decodes and sends one message.
pub async fn deliver(
    mailer: &Mailer,
    type_id: Option<&str>,
    body: Result<String, DecodeError>,
) -> Result<EmailDto, Failure> {
    let email = email::decode(type_id, &body?)?;
    mailer.send(&email).await?;
    Ok(email)
}

/// The text of a message body: an AMQP string value (a JMS `TextMessage`) or data sections in
/// UTF-8 (a JMS `BytesMessage`).
pub fn body_text(body: &Body<Value>) -> Result<String, DecodeError> {
    match body {
        Body::Value(value) => match &value.0 {
            Value::String(text) => Ok(text.clone()),
            _ => Err(DecodeError::NotText),
        },
        Body::Data(sections) => {
            let bytes: Vec<u8> = sections
                .iter()
                .flat_map(|section| section.0.iter().copied())
                .collect();
            String::from_utf8(bytes).map_err(|_| DecodeError::NotText)
        }
        Body::Sequence(_) | Body::Empty => Err(DecodeError::NotText),
    }
}

/// Opens a connection and a session to the broker.
pub async fn open(
    config: &BrokerConfig,
) -> Result<(ConnectionHandle<()>, SessionHandle<()>), BrokerError> {
    let url = config.url();
    let connecting = Connection::builder()
        .container_id(format!("consumer-{}", uuid::Uuid::new_v4()))
        .sasl_profile(SaslProfile::Plain {
            username: config.user.clone(),
            password: config.password.clone(),
        })
        .idle_time_out(IDLE_TIMEOUT_MS)
        .open(url.as_str());
    let mut connection = tokio::time::timeout(CONNECT_TIMEOUT, connecting)
        .await
        .map_err(|_| BrokerError::ConnectTimeout(url.clone()))?
        .map_err(|source| BrokerError::Connect {
            url: url.clone(),
            source: Box::new(source),
        })?;
    let session = Session::begin(&mut connection)
        .await
        .map_err(|source| BrokerError::Session {
            url,
            source: Box::new(source),
        })?;
    Ok((connection, session))
}

pub struct Listener {
    pub broker: BrokerConfig,
    pub queue: String,
    pub mailer: Arc<Mailer>,
    pub metrics: Arc<Metrics>,
}

impl Listener {
    /// Listens until the process ends, reconnecting every [`RECOVERY_INTERVAL`].
    pub async fn run(self) {
        let mut reported = false;
        loop {
            match self.consume().await {
                Ok(()) => reported = false,
                Err(error) => {
                    if !reported {
                        tracing::error!(
                            "Could not listen on queue '{}' ({error}); retrying every {} s",
                            self.queue,
                            RECOVERY_INTERVAL.as_secs()
                        );
                    }
                    reported = true;
                }
            }
            self.metrics.set_connected(false);
            tokio::time::sleep(RECOVERY_INTERVAL).await;
        }
    }

    async fn consume(&self) -> Result<(), BrokerError> {
        let (mut connection, mut session) = open(&self.broker).await?;
        // The `queue` capability makes an absent `email` address an anycast queue, as the Java
        // listener's JMS queue did.
        let source = Source::builder()
            .address(self.queue.clone())
            .capabilities(Array::from(vec![Symbol::from("queue")]))
            .build();
        let mut receiver = Receiver::builder()
            .name(format!("consumer-{}", self.queue))
            .source(source)
            .credit_mode(CreditMode::Auto(1))
            .attach(&mut session)
            .await
            .map_err(|source| BrokerError::Attach {
                queue: self.queue.clone(),
                source: Box::new(source),
            })?;
        self.metrics.set_connected(true);
        tracing::info!(
            "Listening on queue '{}' at {}",
            self.queue,
            self.broker.url()
        );
        let result = loop {
            let delivery = match receiver.recv::<Body<Value>>().await {
                Ok(delivery) => delivery,
                Err(error) => break Err(BrokerError::Receive(Box::new(error))),
            };
            if let Err(error) = self.handle(&receiver, &delivery).await {
                break Err(BrokerError::Settle(Box::new(error)));
            }
        };
        let _ = receiver.close().await;
        let _ = session.end().await;
        let _ = connection.close().await;
        tracing::warn!("Lost the listener on queue '{}'", self.queue);
        result
    }

    async fn handle(
        &self,
        receiver: &Receiver,
        delivery: &Delivery<Body<Value>>,
    ) -> Result<(), fe2o3_amqp::link::DispositionError> {
        let message = delivery.message();
        let type_id = message
            .application_properties
            .as_ref()
            .and_then(|properties| properties.get(TYPE_ID_PROPERTY))
            .and_then(|value| match value {
                SimpleValue::String(text) => Some(text.as_str()),
                _ => None,
            });
        let delivery_count = message
            .header
            .as_ref()
            .map_or(0, |header| header.delivery_count);
        match deliver(&self.mailer, type_id, body_text(delivery.body())).await {
            Ok(email) => {
                self.metrics.sent(email.template);
                tracing::info!(
                    "Sent {} email to {}",
                    email.template_name(),
                    email.to.as_deref().unwrap_or_default()
                );
                receiver.accept(delivery).await
            }
            Err(failure) => {
                let attempt = delivery_count.saturating_add(1);
                match after_failure(delivery_count) {
                    AfterFailure::Redeliver => {
                        self.metrics.failed_attempt();
                        tracing::warn!(
                            "Email delivery {attempt} of {MAX_DELIVERIES} failed, redelivering in {} s: {failure}",
                            REDELIVERY_DELAY.as_secs()
                        );
                        tokio::time::sleep(REDELIVERY_DELAY).await;
                        receiver
                            .modify(
                                delivery,
                                Modified {
                                    delivery_failed: Some(true),
                                    undeliverable_here: None,
                                    message_annotations: None,
                                },
                            )
                            .await
                    }
                    AfterFailure::DeadLetter => {
                        self.metrics.dead_lettered();
                        tracing::error!(
                            "Email delivery {attempt} of {MAX_DELIVERIES} failed, moving the message to the dead-letter queue: {failure}"
                        );
                        // Artemis moves a rejected message to the address's dead-letter address.
                        let error = definitions::Error::new(
                            AmqpError::InternalError,
                            failure.to_string(),
                            None,
                        );
                        receiver.reject(delivery, error).await
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use fe2o3_amqp::types::messaging::{AmqpValue, Data};
    use fe2o3_amqp::types::primitives::Binary;

    use super::*;

    #[test]
    fn seven_deliveries_then_the_dead_letter_queue() {
        let outcomes: Vec<_> = (0..9).map(after_failure).collect();
        assert_eq!(&outcomes[..6], &[AfterFailure::Redeliver; 6]);
        assert_eq!(&outcomes[6..], &[AfterFailure::DeadLetter; 3]);
        assert_eq!(after_failure(u32::MAX), AfterFailure::DeadLetter);
    }

    #[test]
    fn text_and_byte_bodies_are_read_as_text() {
        let text = Body::Value(AmqpValue(Value::String("{\"to\":\"a\"}".into())));
        assert_eq!(body_text(&text).unwrap(), "{\"to\":\"a\"}");
        let bytes = Body::Data(
            vec![
                Data(Binary::from("{\"to\":".as_bytes().to_vec())),
                Data(Binary::from("\"ż\"}".as_bytes().to_vec())),
            ]
            .into(),
        );
        assert_eq!(body_text(&bytes).unwrap(), "{\"to\":\"ż\"}");
    }

    #[test]
    fn other_bodies_are_not_text() {
        assert_eq!(
            body_text(&Body::Value(AmqpValue(Value::Long(5)))),
            Err(DecodeError::NotText)
        );
        assert_eq!(body_text(&Body::Empty), Err(DecodeError::NotText));
        let invalid = Body::Data(vec![Data(Binary::from(vec![0xff, 0xfe]))].into());
        assert_eq!(body_text(&invalid), Err(DecodeError::NotText));
    }

    #[test]
    fn the_seventh_delivery_is_the_last() {
        // `delivery_count` counts earlier failed deliveries: 5 means this is delivery 6.
        assert_eq!(after_failure(5), AfterFailure::Redeliver);
        assert_eq!(after_failure(6), AfterFailure::DeadLetter);
        assert_eq!(MAX_DELIVERIES, 7);
        assert_eq!(REDELIVERY_DELAY, Duration::from_secs(1));
        assert_eq!(RECOVERY_INTERVAL, Duration::from_secs(5));
    }

    #[test]
    fn empty_text_and_empty_data_are_text() {
        let empty_text = Body::Value(AmqpValue(Value::String(String::new())));
        let no_sections = Body::Data(Vec::<Data>::new().into());

        assert_eq!(body_text(&empty_text).unwrap(), "");
        assert_eq!(body_text(&no_sections).unwrap(), "");
    }

    #[test]
    fn a_character_split_across_data_sections_is_joined() {
        let bytes = "ż".as_bytes();
        let split = Body::Data(
            vec![
                Data(Binary::from(bytes[..1].to_vec())),
                Data(Binary::from(bytes[1..].to_vec())),
            ]
            .into(),
        );

        assert_eq!(body_text(&split).unwrap(), "ż");
    }

    #[test]
    fn symbols_binary_values_and_sequences_are_not_text() {
        use fe2o3_amqp::types::messaging::AmqpSequence;

        for body in [
            Body::Value(AmqpValue(Value::Symbol(Symbol::from("email")))),
            Body::Value(AmqpValue(Value::Binary(Binary::from(b"{}".to_vec())))),
            Body::Value(AmqpValue(Value::Null)),
            Body::Sequence(vec![AmqpSequence(vec![Value::String("{}".into())])].into()),
        ] {
            assert_eq!(body_text(&body), Err(DecodeError::NotText), "{body:?}");
        }
    }

    fn mailer(port: u16) -> Mailer {
        Mailer::new("127.0.0.1", port, "awesome@testing.com").unwrap()
    }

    /// A local port nothing listens on.
    async fn closed_port() -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    }

    const EMAIL: &str = r#"{"to":"u@example.test","subject":"s","message":"m"}"#;

    #[tokio::test]
    async fn a_body_that_is_not_text_fails_before_decoding() {
        let failure = deliver(&mailer(1), Some("EmailDTO"), Err(DecodeError::NotText))
            .await
            .unwrap_err();

        assert!(matches!(failure, Failure::Decode(DecodeError::NotText)));
        assert_eq!(failure.to_string(), "The message body is not text");
    }

    #[tokio::test]
    async fn decode_and_build_errors_fail_without_contacting_smtp() {
        let mailer = mailer(closed_port().await);

        let unknown = deliver(&mailer, Some("Foo"), Ok(EMAIL.into())).await;
        assert!(matches!(
            unknown,
            Err(Failure::Decode(DecodeError::UnknownTypeId(_)))
        ));

        let no_recipient = deliver(&mailer, Some("EmailDTO"), Ok("{}".into())).await;
        assert!(matches!(
            no_recipient,
            Err(Failure::Mail(MailError::NoRecipient))
        ));
    }

    #[tokio::test]
    async fn an_unreachable_smtp_server_fails_the_attempt() {
        let port = closed_port().await;

        let failure = deliver(&mailer(port), Some("EmailDTO"), Ok(EMAIL.into()))
            .await
            .unwrap_err();

        assert!(
            matches!(&failure, Failure::Mail(MailError::Smtp { server, .. }) if *server == format!("127.0.0.1:{port}")),
            "{failure}"
        );
        assert!(
            failure
                .to_string()
                .starts_with(&format!("SMTP delivery to 127.0.0.1:{port} failed: ")),
            "{failure}"
        );
    }

    #[test]
    fn broker_errors_name_the_url() {
        assert_eq!(
            BrokerError::ConnectTimeout("amqp://activemq:61616".into()).to_string(),
            "timed out connecting to amqp://activemq:61616"
        );
    }
}
