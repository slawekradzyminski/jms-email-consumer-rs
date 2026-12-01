//! `jms-email-consumer-rs [healthcheck]`. Any other argument (Compose passes the Java image's
//! `-Xmx64m`) is ignored, so the image replaces the Java one without Compose changes.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use jms_email_consumer_rs::config::{self, Config};
use jms_email_consumer_rs::http::{self, AppState};
use jms_email_consumer_rs::listener::Listener;
use jms_email_consumer_rs::logging;
use jms_email_consumer_rs::mailer::Mailer;
use jms_email_consumer_rs::metrics::Metrics;

fn main() -> ExitCode {
    let started_at = SystemTime::now();
    let started = Instant::now();
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        return healthcheck();
    }
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("consumer: invalid configuration: {error}");
            return ExitCode::FAILURE;
        }
    };
    logging::init(config.log_format);
    logging::install_panic_hook();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!("cannot start the runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(run(config, started_at, started))
}

async fn run(config: Config, started_at: SystemTime, started: Instant) -> ExitCode {
    let mailer = match Mailer::new(&config.mail_host, config.mail_port, &config.from) {
        Ok(mailer) => Arc::new(mailer),
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", config.port)).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!("cannot listen on port {}: {error}", config.port);
            return ExitCode::FAILURE;
        }
    };
    let startup = started.elapsed().as_secs_f64();
    let metrics = Arc::new(Metrics::new(started_at, started, startup));
    tokio::spawn(
        Listener {
            broker: config.broker.clone(),
            queue: config.destination.clone(),
            mailer: Arc::clone(&mailer),
            metrics: Arc::clone(&metrics),
        }
        .run(),
    );
    tracing::info!(
        "Started consumer in {startup:.3} seconds: port {}, queue '{}', SMTP {}:{}",
        config.port,
        config.destination,
        config.mail_host,
        config.mail_port
    );
    let app = http::router(AppState { metrics, mailer });
    match axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("server failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn shutdown_signal() {
    let interrupt = tokio::signal::ctrl_c();
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    tokio::select! {
        _ = interrupt => {},
        () = terminate => {},
    }
}

/// `GET /actuator/health` on the local port; exit 0 on 200. The distroless image has no shell, so
/// Compose healthchecks run `["CMD", "/jms-email-consumer-rs", "healthcheck"]`.
fn healthcheck() -> ExitCode {
    use std::io::{Read, Write};
    let port = std::env::var("SERVER_PORT")
        .ok()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(config::DEFAULT_PORT);
    let attempt = || -> std::io::Result<bool> {
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let mut stream = std::net::TcpStream::connect_timeout(&address, Duration::from_secs(3))?;
        // The health endpoint waits up to 5 s for the SMTP server.
        stream.set_read_timeout(Some(Duration::from_secs(8)))?;
        stream.write_all(b"GET /actuator/health HTTP/1.0\r\nHost: localhost\r\n\r\n")?;
        let mut head = [0u8; 12];
        stream.read_exact(&mut head)?;
        Ok(head.starts_with(b"HTTP/1.1 200") || head.starts_with(b"HTTP/1.0 200"))
    };
    match attempt() {
        Ok(true) => ExitCode::SUCCESS,
        _ => ExitCode::FAILURE,
    }
}
