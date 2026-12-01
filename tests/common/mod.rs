//! Test fixtures: an in-process SMTP server that records what it receives, and an Artemis broker.
//!
//! The broker is `TEST_BROKER_URL` (`amqp://host:port`, user and password `admin`) when set;
//! otherwise a throwaway `apache/artemis` container on a random local port, removed when the test
//! process exits. Without Docker the broker tests fail when `CI` is set and print `SKIPPED:` and
//! pass locally.

#![allow(dead_code, reason = "each test binary uses a part of the fixtures")]

use std::io::Write as _;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fe2o3_amqp::types::messaging::{
    ApplicationProperties, Body, Header, Message, Outcome, Properties, Source, Target,
};
use fe2o3_amqp::types::primitives::{Array, Symbol, Value};
use fe2o3_amqp::{Receiver, Sender};
use jms_email_consumer_rs::config::BrokerConfig;
use jms_email_consumer_rs::listener;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

const ARTEMIS_IMAGE: &str =
    "apache/artemis:2.55.0@sha256:a192eee9c46e6352625ca9dbf0beebe4a34c363111c628bbb10c4aff1227341d";

/// One email as the SMTP server received it.
#[derive(Clone, Debug)]
pub struct Received {
    pub from: String,
    pub to: Vec<String>,
    /// The DATA section with CRLF line ends, up to the terminating `.` line.
    pub data: String,
}

impl Received {
    pub fn header(&self, name: &str) -> Option<&str> {
        let prefix = format!("{name}: ");
        self.data
            .split("\r\n\r\n")
            .next()?
            .split("\r\n")
            .find_map(|line| line.strip_prefix(prefix.as_str()))
    }

    pub fn body(&self) -> &str {
        self.data
            .split_once("\r\n\r\n")
            .map_or("", |(_, body)| body)
    }
}

/// A minimal SMTP server on a random local port.
#[derive(Clone)]
pub struct Smtp {
    pub port: u16,
    pub received: Arc<Mutex<Vec<Received>>>,
    /// The next this many DATA commands are answered `451` (a temporary failure).
    pub fail_next: Arc<AtomicUsize>,
}

impl Smtp {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let smtp = Smtp {
            port: listener.local_addr().unwrap().port(),
            received: Arc::default(),
            fail_next: Arc::default(),
        };
        let server = smtp.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let server = server.clone();
                tokio::spawn(async move {
                    let _ = server.session(stream).await;
                });
            }
        });
        smtp
    }

    async fn session(&self, stream: tokio::net::TcpStream) -> std::io::Result<()> {
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read);
        write.write_all(b"220 test SMTP\r\n").await?;
        let (mut from, mut to) = (String::new(), Vec::new());
        loop {
            let mut line = String::new();
            if lines.read_line(&mut line).await? == 0 {
                return Ok(());
            }
            let command = line.trim_end().to_ascii_uppercase();
            let reply: &[u8] = if command.starts_with("EHLO") || command.starts_with("HELO") {
                b"250-test\r\n250 8BITMIME\r\n"
            } else if command.starts_with("MAIL FROM:") {
                from = address(&line);
                to.clear();
                b"250 OK\r\n"
            } else if command.starts_with("RCPT TO:") {
                to.push(address(&line));
                b"250 OK\r\n"
            } else if command == "DATA" {
                write.write_all(b"354 go ahead\r\n").await?;
                let mut data = String::new();
                loop {
                    let mut line = String::new();
                    if lines.read_line(&mut line).await? == 0 {
                        return Ok(());
                    }
                    if line == ".\r\n" {
                        break;
                    }
                    data.push_str(line.strip_prefix('.').unwrap_or(&line));
                }
                let failing = self
                    .fail_next
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
                if failing {
                    b"451 try again later\r\n"
                } else {
                    self.received.lock().unwrap().push(Received {
                        from: from.clone(),
                        to: to.clone(),
                        data,
                    });
                    b"250 queued\r\n"
                }
            } else if command == "QUIT" {
                write.write_all(b"221 bye\r\n").await?;
                return Ok(());
            } else if command == "RSET" || command == "NOOP" {
                b"250 OK\r\n"
            } else {
                b"502 not implemented\r\n"
            };
            write.write_all(reply).await?;
        }
    }

    pub fn received(&self) -> Vec<Received> {
        self.received.lock().unwrap().clone()
    }

    /// Waits until `count` emails arrived.
    pub async fn wait_for(&self, count: usize, within: Duration) -> Vec<Received> {
        let deadline = Instant::now() + within;
        loop {
            let received = self.received();
            if received.len() >= count || Instant::now() > deadline {
                return received;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn address(line: &str) -> String {
    let start = line.find('<').map_or(0, |i| i + 1);
    let end = line.rfind('>').unwrap_or(line.len());
    line[start..end].to_string()
}

/// The test broker, or `None` when the broker tests are skipped.
pub fn broker() -> Option<BrokerConfig> {
    static BROKER: OnceLock<Option<BrokerConfig>> = OnceLock::new();
    BROKER
        .get_or_init(|| {
            let (host, port) = if let Ok(url) = std::env::var("TEST_BROKER_URL") {
                jms_email_consumer_rs::config::parse_broker_url(&url).expect("TEST_BROKER_URL")
            } else {
                let docker = Command::new("docker")
                    .args(["info", "--format", "{{.ServerVersion}}"])
                    .output()
                    .is_ok_and(|out| out.status.success());
                if !docker {
                    assert!(
                        std::env::var_os("CI").is_none(),
                        "Docker is not available and TEST_BROKER_URL is not set: \
                         the broker tests need Artemis in CI"
                    );
                    let _ = writeln!(
                        std::io::stderr(),
                        "SKIPPED: broker tests (Docker is not available and TEST_BROKER_URL is not set)"
                    );
                    return None;
                }
                ("127.0.0.1".to_string(), start_artemis())
            };
            Some(BrokerConfig {
                host,
                port,
                user: "admin".into(),
                password: "admin".into(),
            })
        })
        .clone()
}

/// An Artemis container on a random local port, removed once this test process is gone.
fn start_artemis() -> u16 {
    let name = format!(
        "consumer-rs-test-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    );
    let started = Command::new("docker")
        .args([
            "run",
            "-d",
            "--rm",
            "--name",
            &name,
            "-p",
            "127.0.0.1::61616",
        ])
        .args(["-e", "ARTEMIS_USER=admin", "-e", "ARTEMIS_PASSWORD=admin"])
        .args([
            "-e",
            "ANONYMOUS_LOGIN=false",
            "-e",
            "EXTRA_ARGS=--no-autotune",
        ])
        .arg(ARTEMIS_IMAGE)
        .output()
        .expect("docker run");
    assert!(
        started.status.success(),
        "cannot start {name}: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    #[expect(
        clippy::zombie_processes,
        reason = "the watcher outlives this process on purpose"
    )]
    Command::new("sh")
        .arg("-c")
        .arg(format!(
            "while kill -0 {} 2>/dev/null; do sleep 1; done; docker rm -f {name} >/dev/null 2>&1",
            std::process::id()
        ))
        .spawn()
        .expect("container watcher");
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let logs = Command::new("docker")
            .args(["logs", &name])
            .output()
            .expect("docker logs");
        if String::from_utf8_lossy(&logs.stdout).contains("AMQ221007") {
            break;
        }
        assert!(Instant::now() < deadline, "Artemis {name} did not start");
        std::thread::sleep(Duration::from_millis(300));
    }
    let mapping = Command::new("docker")
        .args(["port", &name, "61616/tcp"])
        .output()
        .expect("docker port");
    let mapping = String::from_utf8_lossy(&mapping.stdout);
    mapping
        .lines()
        .next()
        .and_then(|line| line.rsplit(':').next())
        .and_then(|port| port.trim().parse().ok())
        .unwrap_or_else(|| panic!("no port mapping for {name}: {mapping:?}"))
}

/// A queue name no other test uses.
pub fn unique_queue(label: &str) -> String {
    format!("{label}-{}", uuid::Uuid::new_v4().simple())
}

/// Sends `body` as a JMS-style text message with the `_awesome_` type id to `queue`.
pub async fn publish(broker: &BrokerConfig, queue: &str, body: &str, type_id: Option<&str>) {
    let (mut connection, mut session) = listener::open(broker).await.unwrap();
    let target = Target::builder()
        .address(queue.to_string())
        .capabilities(Array::from(vec![Symbol::from("queue")]))
        .build();
    let mut sender = Sender::builder()
        .name(format!("test-{}", uuid::Uuid::new_v4()))
        .target(target)
        .attach(&mut session)
        .await
        .unwrap();
    let mut properties = ApplicationProperties::builder();
    if let Some(type_id) = type_id {
        properties = properties.insert("_awesome_", type_id);
    }
    let message = Message::builder()
        .header(Header {
            durable: true,
            ..Header::default()
        })
        .properties(
            Properties::builder()
                .message_id(format!("ID:{}", uuid::Uuid::new_v4()))
                .build(),
        )
        .application_properties(properties.build())
        .value(body.to_string())
        .build();
    let outcome = sender.send(message).await.unwrap();
    assert!(matches!(outcome, Outcome::Accepted(_)), "{outcome:?}");
    let _ = sender.close().await;
    let _ = session.end().await;
    let _ = connection.close().await;
}

/// Takes the text bodies of the messages that arrive on `queue` within `within`.
pub async fn drain(broker: &BrokerConfig, queue: &str, within: Duration) -> Vec<String> {
    let (mut connection, mut session) = listener::open(broker).await.unwrap();
    let mut receiver = Receiver::builder()
        .name(format!("test-{}", uuid::Uuid::new_v4()))
        .source(
            Source::builder()
                .address(queue.to_string())
                .capabilities(Array::from(vec![Symbol::from("queue")]))
                .build(),
        )
        .attach(&mut session)
        .await
        .unwrap();
    let mut bodies = Vec::new();
    let deadline = tokio::time::Instant::now() + within;
    while let Ok(Ok(delivery)) =
        tokio::time::timeout_at(deadline, receiver.recv::<Body<Value>>()).await
    {
        receiver.accept(&delivery).await.unwrap();
        if let Ok(text) = listener::body_text(delivery.body()) {
            bodies.push(text);
        }
    }
    let _ = receiver.close().await;
    let _ = session.end().await;
    let _ = connection.close().await;
    bodies
}
