//! Rust port of `jms-email-consumer`: reads the emails the backend and notification-service queue
//! on Artemis and delivers them over SMTP (Mailpit in every stack), with actuator health and
//! Prometheus metrics on port 4002.

pub mod clock;
pub mod config;
pub mod email;
pub mod http;
pub mod listener;
pub mod logging;
pub mod mailer;
pub mod metrics;
