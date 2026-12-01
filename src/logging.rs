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
