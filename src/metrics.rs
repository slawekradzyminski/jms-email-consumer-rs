//! `/actuator/prometheus` in the Prometheus text format: the application and process timings the
//! Java consumer's Micrometer registry exposed under the same names, plus the consumer's own
//! delivery counters and broker connection gauge.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::email::Template;

pub struct Metrics {
    started_at: SystemTime,
    started: Instant,
    /// Seconds from process start until the listener first attached (`application_ready_time`).
    ready_after: Mutex<Option<f64>>,
    started_after: f64,
    sent: Mutex<BTreeMap<&'static str, u64>>,
    failed_attempts: AtomicU64,
    dead_lettered: AtomicU64,
    connected: AtomicBool,
}

impl Metrics {
    /// `started_after`: seconds the process took to read its configuration and bind its port.
    pub fn new(started_at: SystemTime, started: Instant, started_after: f64) -> Self {
        Self {
            started_at,
            started,
            ready_after: Mutex::new(None),
            started_after,
            sent: Mutex::new(BTreeMap::new()),
            failed_attempts: AtomicU64::new(0),
            dead_lettered: AtomicU64::new(0),
            connected: AtomicBool::new(false),
        }
    }

    /// The listener attached to its queue (or lost it).
    pub fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::SeqCst);
        if connected {
            let mut ready = self
                .ready_after
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if ready.is_none() {
                *ready = Some(self.started.elapsed().as_secs_f64());
            }
        }
    }

    pub fn connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    /// An email was handed to the SMTP server. `None` is an email without a template.
    pub fn sent(&self, template: Option<Template>) {
        let label = template.map_or("none", Template::name);
        *self
            .sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(label)
            .or_default() += 1;
    }

    /// A delivery attempt failed and the message goes back to the queue.
    pub fn failed_attempt(&self) {
        self.failed_attempts.fetch_add(1, Ordering::SeqCst);
    }

    /// A message failed its last attempt and moved to the dead-letter queue.
    pub fn dead_lettered(&self) {
        self.dead_lettered.fetch_add(1, Ordering::SeqCst);
    }

    #[expect(clippy::cast_precision_loss, reason = "counters far below 2^52")]
    pub fn render(&self) -> String {
        let mut out = String::new();
        let mut gauge = |name: &str, help: &str, value: f64| {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} gauge");
            let _ = writeln!(out, "{name} {value}");
        };
        let start = self
            .started_at
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        gauge(
            "application_started_time_seconds",
            "Time taken to start the application",
            self.started_after,
        );
        if let Some(ready) = *self
            .ready_after
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            gauge(
                "application_ready_time_seconds",
                "Time taken for the application to be ready to service requests",
                ready,
            );
        }
        gauge(
            "process_start_time_seconds",
            "Start time of the process since unix epoch.",
            start,
        );
        gauge(
            "process_uptime_seconds",
            "The uptime of the process",
            self.started.elapsed().as_secs_f64(),
        );
        gauge(
            "consumer_broker_connected",
            "1 while the listener is attached to its queue",
            if self.connected() { 1.0 } else { 0.0 },
        );
        let _ = writeln!(
            out,
            "# HELP consumer_emails_sent_total Emails handed to the SMTP server"
        );
        let _ = writeln!(out, "# TYPE consumer_emails_sent_total counter");
        let sent = self
            .sent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for template in Template::ALL
            .map(Template::name)
            .into_iter()
            .chain(["none"])
        {
            let count = sent.get(template).copied().unwrap_or_default();
            let _ = writeln!(
                out,
                "consumer_emails_sent_total{{template=\"{template}\"}} {}",
                count as f64
            );
        }
        drop(sent);
        for (name, help, value) in [
            (
                "consumer_email_attempts_failed_total",
                "Delivery attempts that failed and returned the message to the queue",
                &self.failed_attempts,
            ),
            (
                "consumer_emails_dead_lettered_total",
                "Messages moved to the dead-letter queue after their last attempt",
                &self.dead_lettered,
            ),
        ] {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} counter");
            let _ = writeln!(out, "{name} {}", value.load(Ordering::SeqCst) as f64);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
        text.lines().find(|line| line.starts_with(prefix))
    }

    #[test]
    fn ready_time_appears_once_the_listener_attached() {
        let metrics = Metrics::new(SystemTime::now(), Instant::now(), 0.01);
        let before = metrics.render();
        assert!(line(&before, "application_ready_time_seconds ").is_none());
        assert_eq!(
            line(&before, "consumer_broker_connected "),
            Some("consumer_broker_connected 0")
        );
        assert_eq!(
            line(&before, "application_started_time_seconds "),
            Some("application_started_time_seconds 0.01")
        );
        metrics.set_connected(true);
        let after = metrics.render();
        assert!(line(&after, "application_ready_time_seconds ").is_some());
        assert!(line(&after, "process_start_time_seconds ").is_some());
        assert!(line(&after, "process_uptime_seconds ").is_some());
        assert_eq!(
            line(&after, "consumer_broker_connected "),
            Some("consumer_broker_connected 1")
        );
    }

    #[test]
    fn delivery_counters_count_per_outcome_and_template() {
        let metrics = Metrics::new(SystemTime::now(), Instant::now(), 0.0);
        metrics.sent(Some(Template::PasswordResetRequested));
        metrics.sent(Some(Template::PasswordResetRequested));
        metrics.sent(None);
        metrics.failed_attempt();
        metrics.dead_lettered();
        let text = metrics.render();
        for expected in [
            "consumer_emails_sent_total{template=\"PASSWORD_RESET_REQUESTED\"} 2",
            "consumer_emails_sent_total{template=\"GENERIC\"} 0",
            "consumer_emails_sent_total{template=\"none\"} 1",
            "consumer_email_attempts_failed_total 1",
            "consumer_emails_dead_lettered_total 1",
        ] {
            assert!(
                text.lines().any(|line| line == expected),
                "{expected} in\n{text}"
            );
        }
    }

    #[test]
    fn every_counter_starts_at_zero_with_help_and_type() {
        let text = Metrics::new(SystemTime::now(), Instant::now(), 0.0).render();

        for (name, kind) in [
            ("application_started_time_seconds", "gauge"),
            ("process_start_time_seconds", "gauge"),
            ("process_uptime_seconds", "gauge"),
            ("consumer_broker_connected", "gauge"),
            ("consumer_emails_sent_total", "counter"),
            ("consumer_email_attempts_failed_total", "counter"),
            ("consumer_emails_dead_lettered_total", "counter"),
        ] {
            assert!(
                text.lines()
                    .any(|line| line.starts_with(&format!("# HELP {name} "))),
                "{name}"
            );
            assert!(
                text.lines()
                    .any(|line| line == format!("# TYPE {name} {kind}")),
                "{name}"
            );
        }
        assert_eq!(
            line(&text, "consumer_email_attempts_failed_total "),
            Some("consumer_email_attempts_failed_total 0")
        );
        assert_eq!(
            line(&text, "consumer_emails_dead_lettered_total "),
            Some("consumer_emails_dead_lettered_total 0")
        );
    }

    #[test]
    fn sent_counters_list_every_template_in_order_then_none() {
        let text = Metrics::new(SystemTime::now(), Instant::now(), 0.0).render();
        let labels: Vec<&str> = text
            .lines()
            .filter_map(|line| line.strip_prefix("consumer_emails_sent_total{template=\""))
            .map(|rest| rest.split('"').next().unwrap())
            .collect();

        assert_eq!(
            labels,
            [
                "GENERIC",
                "PASSWORD_RESET_REQUESTED",
                "PASSWORD_RESET_CONFIRMED",
                "BACK_IN_STOCK",
                "ORDER_SHIPPED",
                "ORDER_DELIVERED",
                "RETURN_UPDATED",
                "none"
            ]
        );
    }

    #[test]
    fn the_ready_time_is_kept_from_the_first_attach() {
        let metrics = Metrics::new(SystemTime::now(), Instant::now(), 0.0);
        metrics.set_connected(true);
        let first = line(&metrics.render(), "application_ready_time_seconds ")
            .unwrap()
            .to_string();

        std::thread::sleep(std::time::Duration::from_millis(5));
        metrics.set_connected(false);
        let detached = metrics.render();
        metrics.set_connected(true);

        assert_eq!(
            line(&detached, "consumer_broker_connected "),
            Some("consumer_broker_connected 0")
        );
        assert_eq!(
            line(&detached, "application_ready_time_seconds "),
            Some(first.as_str())
        );
        assert_eq!(
            line(&metrics.render(), "application_ready_time_seconds "),
            Some(first.as_str())
        );
        assert!(metrics.connected());
    }

    #[test]
    fn the_start_time_is_seconds_since_the_epoch() {
        let started_at = UNIX_EPOCH + std::time::Duration::from_millis(1_500);
        let text = Metrics::new(started_at, Instant::now(), 0.0).render();

        assert_eq!(
            line(&text, "process_start_time_seconds "),
            Some("process_start_time_seconds 1.5")
        );
    }
}
