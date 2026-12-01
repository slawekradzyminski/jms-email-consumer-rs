//! Settings read from the environment with the Java consumer's variable names and defaults
//! (`application.yml` of jms-email-consumer 3.6.0), so the image replaces the Java one without
//! Compose changes.

use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    /// Spring Boot's console layout.
    Plain,
    /// One ECS JSON object per line (`LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs`).
    Ecs,
}

/// Where the broker listens. The Java consumer spoke `OpenWire` to `tcp://host:port`; the same
/// Artemis acceptor also speaks AMQP 1.0, which this port uses.
#[derive(Clone, PartialEq, Eq)]
pub struct BrokerConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

impl BrokerConfig {
    pub fn url(&self) -> String {
        format!("amqp://{}:{}", self.host, self.port)
    }
}

impl fmt::Debug for BrokerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub broker: BrokerConfig,
    /// The queue the emails arrive on (`ACTIVEMQ_DESTINATION`).
    pub destination: String,
    pub mail_host: String,
    pub mail_port: u16,
    /// The sender of every email (`EMAIL_FROM`).
    pub from: String,
    /// The actuator port (`SERVER_PORT`).
    pub port: u16,
    pub log_format: LogFormat,
}

pub const DEFAULT_PORT: u16 = 4002;
const DEFAULT_BROKER_PORT: u16 = 61616;
const DEFAULT_AMQP_PORT: u16 = 5672;

impl Config {
    /// Reads the process environment.
    pub fn from_env() -> Result<Self, String> {
        Self::load(|name| std::env::var(name).ok())
    }

    /// Reads the settings through `lookup` (an environment variable by name).
    pub fn load(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |name: &str, default: &str| {
            lookup(name)
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| default.to_string())
        };
        let (host, port) =
            parse_broker_url(&get("SPRING_ACTIVEMQ_BROKER_URL", "tcp://activemq:61616"))?;
        let destination = get("ACTIVEMQ_DESTINATION", "email");
        let destination = destination
            .strip_prefix("queue://")
            .unwrap_or(&destination)
            .to_string();
        let log_format = match lookup("LOGGING_STRUCTURED_FORMAT_CONSOLE")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "" => LogFormat::Plain,
            "ecs" => LogFormat::Ecs,
            other => {
                return Err(format!(
                    "LOGGING_STRUCTURED_FORMAT_CONSOLE supports only 'ecs' but was '{other}'"
                ));
            }
        };
        Ok(Self {
            broker: BrokerConfig {
                host,
                port,
                // An empty user or password is a value, as in Spring.
                user: lookup("SPRING_ACTIVEMQ_USER").unwrap_or_else(|| "admin".into()),
                password: lookup("SPRING_ACTIVEMQ_PASSWORD").unwrap_or_else(|| "admin".into()),
            },
            destination,
            mail_host: get("SPRING_MAIL_HOST", "mailhog"),
            mail_port: parse_port("SPRING_MAIL_PORT", &get("SPRING_MAIL_PORT", "1025"))?,
            from: get("EMAIL_FROM", "awesome@testing.com"),
            port: parse_port(
                "SERVER_PORT",
                &get("SERVER_PORT", &DEFAULT_PORT.to_string()),
            )?,
            log_format,
        })
    }
}

fn parse_port(name: &str, value: &str) -> Result<u16, String> {
    value
        .trim()
        .parse::<u16>()
        .ok()
        .filter(|port| *port > 0)
        .ok_or_else(|| format!("{name} must be a port number but was '{value}'"))
}

/// The host and port of an `ActiveMQ` broker URL: `tcp://host:port` (or `nio://`, `amqp://`),
/// with optional `?options`, possibly wrapped as `failover:(uri,...)` (the first URI is used).
pub fn parse_broker_url(url: &str) -> Result<(String, u16), String> {
    let invalid = || format!("SPRING_ACTIVEMQ_BROKER_URL is not a tcp:// or amqp:// URL: '{url}'");
    let mut rest = url.trim();
    if let Some(inner) = rest.strip_prefix("failover:") {
        let inner = inner.strip_prefix('(').unwrap_or(inner);
        let end = inner.find([')', ',']).unwrap_or(inner.len());
        rest = &inner[..end];
    }
    let (scheme, authority) = rest.split_once("://").ok_or_else(invalid)?;
    let default_port = match scheme.to_ascii_lowercase().as_str() {
        "tcp" | "nio" => DEFAULT_BROKER_PORT,
        "amqp" => DEFAULT_AMQP_PORT,
        _ => return Err(invalid()),
    };
    let authority = authority.split(['?', '/']).next().unwrap_or_default();
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (host, port.parse::<u16>().map_err(|_| invalid())?),
        None => (authority, default_port),
    };
    if host.is_empty() {
        return Err(invalid());
    }
    Ok((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn load(pairs: &[(&str, &str)]) -> Result<Config, String> {
        let env: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        Config::load(|name| env.get(name).cloned())
    }

    #[test]
    fn defaults_are_the_java_consumers() {
        let config = load(&[]).unwrap();
        assert_eq!(
            config.broker,
            BrokerConfig {
                host: "activemq".into(),
                port: 61616,
                user: "admin".into(),
                password: "admin".into(),
            }
        );
        assert_eq!(config.destination, "email");
        assert_eq!(config.mail_host, "mailhog");
        assert_eq!(config.mail_port, 1025);
        assert_eq!(config.from, "awesome@testing.com");
        assert_eq!(config.port, 4002);
        assert_eq!(config.log_format, LogFormat::Plain);
    }

    #[test]
    fn the_environment_overrides_every_setting() {
        let config = load(&[
            ("SPRING_ACTIVEMQ_BROKER_URL", "tcp://broker.internal:61617"),
            ("SPRING_ACTIVEMQ_USER", "svc"),
            ("SPRING_ACTIVEMQ_PASSWORD", "secret"),
            ("ACTIVEMQ_DESTINATION", "queue://outbound-email"),
            ("SPRING_MAIL_HOST", "mailpit"),
            ("SPRING_MAIL_PORT", "2525"),
            ("EMAIL_FROM", "shop@example.test"),
            ("SERVER_PORT", "14002"),
            ("LOGGING_STRUCTURED_FORMAT_CONSOLE", "ecs"),
        ])
        .unwrap();
        assert_eq!(config.broker.host, "broker.internal");
        assert_eq!(config.broker.port, 61617);
        assert_eq!(config.broker.user, "svc");
        assert_eq!(config.broker.password, "secret");
        assert_eq!(config.destination, "outbound-email");
        assert_eq!(config.mail_host, "mailpit");
        assert_eq!(config.mail_port, 2525);
        assert_eq!(config.from, "shop@example.test");
        assert_eq!(config.port, 14002);
        assert_eq!(config.log_format, LogFormat::Ecs);
    }

    #[test]
    fn invalid_values_are_rejected_at_startup() {
        assert!(load(&[("SPRING_MAIL_PORT", "smtp")]).is_err());
        assert!(load(&[("SERVER_PORT", "0")]).is_err());
        assert!(load(&[("SPRING_ACTIVEMQ_BROKER_URL", "vm://localhost")]).is_err());
        assert!(load(&[("LOGGING_STRUCTURED_FORMAT_CONSOLE", "logstash")]).is_err());
    }

    #[test]
    fn broker_urls_in_the_forms_activemq_clients_accept() {
        let parsed = |url| parse_broker_url(url).unwrap();
        assert_eq!(parsed("tcp://activemq:61616"), ("activemq".into(), 61616));
        assert_eq!(
            parsed("tcp://toxiproxy:26161?wireFormat.maxInactivityDuration=0"),
            ("toxiproxy".into(), 26161)
        );
        assert_eq!(parsed("amqp://localhost"), ("localhost".into(), 5672));
        assert_eq!(parsed("nio://broker"), ("broker".into(), 61616));
        assert_eq!(
            parsed("failover:(tcp://primary:61616,tcp://backup:61616)?randomize=false"),
            ("primary".into(), 61616)
        );
        assert!(parse_broker_url("tcp://:61616").is_err());
        assert!(parse_broker_url("tcp://activemq:port").is_err());
        assert!(parse_broker_url("activemq:61616").is_err());
    }

    #[test]
    fn debug_output_hides_the_broker_password() {
        let config = load(&[("SPRING_ACTIVEMQ_PASSWORD", "hunter2")]).unwrap();
        assert!(!format!("{config:?}").contains("hunter2"));
    }

    #[test]
    fn ports_are_trimmed_and_must_be_1_to_65535() {
        assert_eq!(
            load(&[("SPRING_MAIL_PORT", " 2525 ")]).unwrap().mail_port,
            2525
        );
        assert_eq!(load(&[("SERVER_PORT", "65535")]).unwrap().port, 65535);
        for value in ["65536", "-1", "0", "4002.0"] {
            assert_eq!(
                load(&[("SERVER_PORT", value)]).unwrap_err(),
                format!("SERVER_PORT must be a port number but was '{value}'")
            );
        }
    }

    #[test]
    fn blank_values_fall_back_to_the_defaults() {
        let config = load(&[
            ("SPRING_ACTIVEMQ_BROKER_URL", " "),
            ("ACTIVEMQ_DESTINATION", ""),
            ("SPRING_MAIL_HOST", "  "),
            ("SERVER_PORT", ""),
            ("LOGGING_STRUCTURED_FORMAT_CONSOLE", "  "),
        ])
        .unwrap();

        assert_eq!(config, load(&[]).unwrap());
    }

    #[test]
    fn an_empty_broker_user_or_password_is_kept() {
        let config = load(&[
            ("SPRING_ACTIVEMQ_USER", ""),
            ("SPRING_ACTIVEMQ_PASSWORD", ""),
        ])
        .unwrap();

        assert_eq!(config.broker.user, "");
        assert_eq!(config.broker.password, "");
    }

    #[test]
    fn the_log_format_ignores_case_and_whitespace() {
        assert_eq!(
            load(&[("LOGGING_STRUCTURED_FORMAT_CONSOLE", " ECS ")])
                .unwrap()
                .log_format,
            LogFormat::Ecs
        );
        assert_eq!(
            load(&[("LOGGING_STRUCTURED_FORMAT_CONSOLE", "Logstash")]).unwrap_err(),
            "LOGGING_STRUCTURED_FORMAT_CONSOLE supports only 'ecs' but was 'logstash'"
        );
    }

    #[test]
    fn the_destination_may_omit_the_queue_prefix() {
        assert_eq!(
            load(&[("ACTIVEMQ_DESTINATION", "outbound")])
                .unwrap()
                .destination,
            "outbound"
        );
        assert_eq!(
            load(&[("ACTIVEMQ_DESTINATION", "topic://news")])
                .unwrap()
                .destination,
            "topic://news"
        );
    }

    #[test]
    fn more_broker_url_forms() {
        let parsed = |url| parse_broker_url(url).unwrap();
        assert_eq!(parsed("TCP://Broker:1"), ("Broker".into(), 1));
        assert_eq!(parsed("  amqp://host:5673/vhost  "), ("host".into(), 5673));
        assert_eq!(parsed("tcp://activemq"), ("activemq".into(), 61616));
        assert_eq!(parsed("failover:tcp://a:2"), ("a".into(), 2));
        assert_eq!(parsed("failover:(tcp://only:3)"), ("only".into(), 3));
        assert_eq!(parsed("tcp://[::1]:61616"), ("[::1]".into(), 61616));
    }

    #[test]
    fn broken_broker_urls_are_explained() {
        for url in [
            "",
            "tcp://",
            "tcp://host:",
            "tcp://host:70000",
            "ssl://host:1",
            "failover:()",
        ] {
            assert_eq!(
                parse_broker_url(url),
                Err(format!(
                    "SPRING_ACTIVEMQ_BROKER_URL is not a tcp:// or amqp:// URL: '{url}'"
                )),
                "{url:?}"
            );
        }
    }

    #[test]
    fn the_broker_url_is_amqp_on_the_configured_port() {
        let config = load(&[("SPRING_ACTIVEMQ_BROKER_URL", "tcp://activemq:61616")]).unwrap();

        assert_eq!(config.broker.url(), "amqp://activemq:61616");
        assert!(format!("{:?}", config.broker).contains("password: \"<redacted>\""));
    }
}
