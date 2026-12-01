//! Artemis → listener → SMTP, against a real broker and an in-process SMTP server.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use common::{Smtp, broker, drain, publish, unique_queue};
use jms_email_consumer_rs::config::BrokerConfig;
use jms_email_consumer_rs::listener::{Listener, MAX_DELIVERIES};
use jms_email_consumer_rs::mailer::Mailer;
use jms_email_consumer_rs::metrics::Metrics;
use tokio::task::JoinHandle;

const FQCN: Option<&str> = Some("com.awesome.testing.dto.email.EmailDto");
const SHORT: Option<&str> = Some("EmailDTO");

struct Running {
    metrics: Arc<Metrics>,
    handle: JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn listen(broker: &BrokerConfig, queue: &str, smtp: &Smtp) -> Running {
    let metrics = Arc::new(Metrics::new(SystemTime::now(), Instant::now(), 0.0));
    let mailer = Arc::new(Mailer::new("127.0.0.1", smtp.port, "awesome@testing.com").unwrap());
    let handle = tokio::spawn(
        Listener {
            broker: broker.clone(),
            queue: queue.to_string(),
            mailer,
            metrics: Arc::clone(&metrics),
        }
        .run(),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while !metrics.connected() {
        assert!(Instant::now() < deadline, "the listener did not attach");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Running { metrics, handle }
}

fn metric(metrics: &Metrics, series: &str) -> String {
    let text = metrics.render();
    text.lines()
        .find_map(|line| {
            line.strip_prefix(series)?
                .strip_prefix(' ')
                .map(str::to_string)
        })
        .unwrap_or_else(|| panic!("{series} missing from\n{text}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delivers_producer_emails_unchanged_and_in_queue_order() {
    let Some(broker) = broker() else { return };
    let smtp = Smtp::start().await;
    let queue = unique_queue("email-order");
    let running = listen(&broker, &queue, &smtp).await;

    let reset = r#"{"to":"contract.user@example.com","subject":"Password reset requested",
        "message":"Hi contract-user,\n\nUse https://awesome.example/reset?token=t within 15 minutes.\n",
        "template":"PASSWORD_RESET_REQUESTED","properties":{"username":"contract-user","expiresInMinutes":"15"}}"#;
    publish(&broker, &queue, reset, FQCN).await;
    publish(&broker, &queue, r#"{"to":"generic@example.test","subject":"Generic","message":"Generic body","template":"GENERIC","properties":{}}"#, SHORT).await;
    publish(&broker, &queue, r#"{"to":"unknown@example.test","subject":"Unknown template","message":"Delivered as GENERIC","template":"NOT_A_TEMPLATE"}"#, Some("com.awesome.testing.dto.email.EmailDTO")).await;
    publish(
        &broker,
        &queue,
        r#"{"to":"Jane Doe <jane@example.test>","subject":"Zażółć ✓","message":"Treść ✓"}"#,
        SHORT,
    )
    .await;

    let received = smtp.wait_for(4, Duration::from_secs(20)).await;
    let recipients: Vec<_> = received.iter().map(|r| r.to.clone()).collect();
    assert_eq!(
        recipients,
        [
            vec!["contract.user@example.com".to_string()],
            vec!["generic@example.test".into()],
            vec!["unknown@example.test".into()],
            vec!["jane@example.test".into()],
        ]
    );
    assert!(received.iter().all(|r| r.from == "awesome@testing.com"));
    // The backend's subject and text, not a template of the consumer's.
    assert_eq!(
        received[0].header("Subject"),
        Some("Password reset requested")
    );
    assert_eq!(
        received[0].body(),
        "Hi contract-user,\r\n\r\nUse https://awesome.example/reset?token=t within 15 minutes.\r\n"
    );
    assert_eq!(received[1].body(), "Generic body\r\n");
    assert_eq!(received[2].header("Subject"), Some("Unknown template"));
    assert_eq!(
        received[3].header("To"),
        Some("\"Jane Doe\" <jane@example.test>")
    );

    assert_eq!(
        metric(
            &running.metrics,
            "consumer_emails_sent_total{template=\"PASSWORD_RESET_REQUESTED\"}"
        ),
        "1"
    );
    assert_eq!(
        metric(
            &running.metrics,
            "consumer_emails_sent_total{template=\"GENERIC\"}"
        ),
        "2"
    );
    assert_eq!(
        metric(
            &running.metrics,
            "consumer_emails_sent_total{template=\"none\"}"
        ),
        "1"
    );
    assert_eq!(
        metric(&running.metrics, "consumer_email_attempts_failed_total"),
        "0"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_that_cannot_be_delivered_moves_to_the_dlq_after_seven_deliveries() {
    let Some(broker) = broker() else { return };
    let smtp = Smtp::start().await;
    let queue = unique_queue("email-poison");
    let running = listen(&broker, &queue, &smtp).await;
    let marker = uuid::Uuid::new_v4().to_string();
    let poison = format!("not json {marker}");

    let started = Instant::now();
    publish(&broker, &queue, &poison, SHORT).await;
    publish(
        &broker,
        &queue,
        r#"{"to":"sentinel@example.test","subject":"Sentinel","message":"after the poison"}"#,
        SHORT,
    )
    .await;

    // The queue is read in order: the sentinel waits for the poison message's last delivery.
    let received = smtp.wait_for(1, Duration::from_secs(30)).await;
    assert_eq!(received.len(), 1, "the sentinel was not delivered");
    assert_eq!(received[0].to, ["sentinel@example.test"]);
    let waited = started.elapsed();
    let redeliveries = MAX_DELIVERIES - 1;
    assert!(
        waited >= Duration::from_secs(u64::from(redeliveries)),
        "seven deliveries one second apart, but the sentinel came after {waited:?}"
    );
    assert_eq!(
        metric(&running.metrics, "consumer_email_attempts_failed_total"),
        redeliveries.to_string()
    );
    assert_eq!(
        metric(&running.metrics, "consumer_emails_dead_lettered_total"),
        "1"
    );

    // The broker's dead-letter queue holds the message unchanged.
    let dead = drain(&broker, "DLQ", Duration::from_secs(3)).await;
    assert!(dead.contains(&poison), "{poison:?} not in DLQ: {dead:?}");
    // And the source queue is empty.
    assert_eq!(
        drain(&broker, &queue, Duration::from_millis(500)).await,
        Vec::<String>::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_smtp_failure_is_retried_until_the_server_accepts_the_email() {
    let Some(broker) = broker() else { return };
    let smtp = Smtp::start().await;
    smtp.fail_next.store(2, std::sync::atomic::Ordering::SeqCst);
    let queue = unique_queue("email-smtp");
    let running = listen(&broker, &queue, &smtp).await;

    publish(
        &broker,
        &queue,
        r#"{"to":"retry@example.test","subject":"Retry","message":"third time lucky"}"#,
        SHORT,
    )
    .await;

    let received = smtp.wait_for(1, Duration::from_secs(20)).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body(), "third time lucky\r\n");
    assert_eq!(
        metric(&running.metrics, "consumer_email_attempts_failed_total"),
        "2"
    );
    assert_eq!(
        metric(&running.metrics, "consumer_emails_dead_lettered_total"),
        "0"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(smtp.received().len(), 1, "delivered exactly once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_without_a_known_type_id_or_recipient_are_dead_lettered() {
    let Some(broker) = broker() else { return };
    let smtp = Smtp::start().await;
    let queue = unique_queue("email-contract");
    let running = listen(&broker, &queue, &smtp).await;

    let valid = r#"{"to":"x@example.test","subject":"s","message":"m"}"#;
    publish(&broker, &queue, valid, None).await;
    publish(&broker, &queue, valid, Some("Foo")).await;
    publish(
        &broker,
        &queue,
        r#"{"subject":"no recipient","message":"m"}"#,
        SHORT,
    )
    .await;
    publish(
        &broker,
        &queue,
        r#"{"to":"last@example.test","subject":"Last","message":"m"}"#,
        SHORT,
    )
    .await;

    let received = smtp.wait_for(1, Duration::from_secs(60)).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].to, ["last@example.test"]);
    assert_eq!(
        metric(&running.metrics, "consumer_emails_dead_lettered_total"),
        "3"
    );
}
