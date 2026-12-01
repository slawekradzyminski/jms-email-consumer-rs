//! Console logs in Spring Boot's two shapes: its plain console layout, or one ECS JSON object per
//! line (`LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs`). `RUST_LOG` overrides the default `info` level.

use std::fmt::{self, Write as _};

use serde_json::{Map, Value, json};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{EnvFilter, fmt as tfmt, prelude::*};

use crate::config::LogFormat;

const SERVICE: &str = "consumer";

pub fn init(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,fe2o3_amqp=warn,lettre=warn,hyper=warn"));
    let layer = tfmt::layer()
        .event_format(Formatter { format })
        .with_writer(std::io::stdout);
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(layer)
        .try_init();
}

/// Logs a panic as one ERROR line in the configured format; `RUST_BACKTRACE=1` adds the trace.
pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let payload = info.payload();
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic payload");
        let location = info
            .location()
            .map_or_else(|| "unknown location".to_string(), ToString::to_string);
        let backtrace = std::backtrace::Backtrace::capture();
        if backtrace.status() == std::backtrace::BacktraceStatus::Captured {
            tracing::error!(target: "panic", "panicked at {location}: {message}\n{backtrace}");
        } else {
            tracing::error!(target: "panic", "panicked at {location}: {message}");
        }
    }));
}

struct Formatter {
    format: LogFormat,
}

#[derive(Default)]
struct Fields {
    message: String,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            let _ = write!(self.message, " {}={value}", field.name());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.message, " {}={value:?}", field.name());
        }
    }
}

fn level_name(level: Level) -> &'static str {
    match level {
        Level::ERROR => "ERROR",
        Level::WARN => "WARN",
        Level::INFO => "INFO",
        Level::DEBUG => "DEBUG",
        Level::TRACE => "TRACE",
    }
}

impl<S, N> FormatEvent<S, N> for Formatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let metadata = event.metadata();
        let now = crate::clock::now();
        let thread = std::thread::current();
        let thread_name = thread.name().unwrap_or("worker");
        match self.format {
            LogFormat::Plain => writeln!(
                writer,
                "{now} {:>5} {} --- [{SERVICE}] [{thread_name:>15}] {:<40} : {}",
                level_name(*metadata.level()),
                std::process::id(),
                metadata.target(),
                fields.message,
            ),
            LogFormat::Ecs => {
                let mut line = Map::new();
                line.insert("@timestamp".into(), json!(now));
                line.insert(
                    "log".into(),
                    json!({"level": level_name(*metadata.level()), "logger": metadata.target()}),
                );
                line.insert(
                    "process".into(),
                    json!({"pid": std::process::id(), "thread": {"name": thread_name}}),
                );
                line.insert("service".into(), json!({"name": SERVICE, "node": {}}));
                line.insert("message".into(), json!(fields.message));
                line.insert("ecs".into(), json!({"version": "8.11"}));
                writeln!(writer, "{}", Value::Object(line))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// The lines `emit` logs through a [`Formatter`] of `format`.
    fn capture(format: LogFormat, emit: impl FnOnce()) -> String {
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::registry().with(
            tfmt::layer()
                .event_format(Formatter { format })
                .with_writer(move || writer.clone()),
        );
        tracing::subscriber::with_default(subscriber, emit);
        String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn plain_lines_follow_spring_boots_console_layout() {
        let text = capture(LogFormat::Plain, || {
            tracing::info!(target: "listener", count = 3, "Sent {} email", "GENERIC");
        });
        let (timestamp, rest) = text.split_once(' ').unwrap();

        assert_eq!(timestamp.len(), 24, "{text}");
        assert!(
            rest.starts_with(&format!(" INFO {} --- [consumer] [", std::process::id())),
            "{text}"
        );
        assert!(
            text.ends_with(&format!(
                "] {:<40} : Sent GENERIC email count=3\n",
                "listener"
            )),
            "{text}"
        );
    }

    #[test]
    fn ecs_lines_are_one_json_object_each() {
        let text = capture(LogFormat::Ecs, || {
            tracing::warn!(target: "listener", "first");
            tracing::error!(target: "panic", reason = "x", "second");
        });
        let lines: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();

        assert_eq!(lines.len(), 2, "{text}");
        assert_eq!(
            lines[0]["log"],
            json!({"level": "WARN", "logger": "listener"})
        );
        assert_eq!(lines[0]["message"], "first");
        assert_eq!(lines[1]["log"]["level"], "ERROR");
        assert_eq!(lines[1]["message"], "second reason=x");
        assert_eq!(lines[0]["service"], json!({"name": "consumer", "node": {}}));
        assert_eq!(lines[0]["ecs"], json!({"version": "8.11"}));
        assert_eq!(lines[0]["process"]["pid"], std::process::id());
        assert!(lines[0]["@timestamp"].as_str().unwrap().ends_with('Z'));
    }

    #[test]
    fn level_names_are_upper_case() {
        assert_eq!(
            [
                Level::ERROR,
                Level::WARN,
                Level::INFO,
                Level::DEBUG,
                Level::TRACE
            ]
            .map(level_name),
            ["ERROR", "WARN", "INFO", "DEBUG", "TRACE"]
        );
    }
}
