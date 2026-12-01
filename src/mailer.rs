//! SMTP delivery: one plain-text UTF-8 message per email, sent over a fresh unauthenticated SMTP
//! connection (Mailpit in every stack), as Spring's `JavaMailSender` sent a `SimpleMailMessage`.

use std::time::Duration;

use lettre::message::header::ContentType;
use lettre::message::{Mailbox, Message};
use lettre::transport::smtp::AsyncSmtpTransport;
use lettre::{AsyncTransport, Tokio1Executor};

use crate::email::EmailDto;

/// One SMTP conversation (connect, EHLO, envelope, data) must finish within this time.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// The health probe's connect and EHLO.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Why an email was not delivered. Each one fails the delivery attempt.
#[derive(Debug, thiserror::Error)]
pub enum MailError {
    #[error("The email has no recipient")]
    NoRecipient,
    #[error("Illegal address in string ``{0}''")]
    InvalidRecipient(String),
    #[error("The email has no message text")]
    NoContent,
    #[error("Could not build the email: {0}")]
    Build(#[from] lettre::error::Error),
    #[error("SMTP delivery to {server} failed: {source}")]
    Smtp {
        server: String,
        #[source]
        source: lettre::transport::smtp::Error,
    },
}

pub struct Mailer {
    transport: AsyncSmtpTransport<Tokio1Executor>,
    probe: AsyncSmtpTransport<Tokio1Executor>,
    server: String,
    from: Mailbox,
}

impl Mailer {
    /// `from` must be an email address (`EMAIL_FROM`), optionally with a display name.
    pub fn new(host: &str, port: u16, from: &str) -> Result<Self, String> {
        let from: Mailbox = from
            .parse()
            .map_err(|e| format!("EMAIL_FROM is not an email address ('{from}'): {e}"))?;
        // Plain SMTP without authentication, as Spring's mail sender was configured.
        let build = |timeout| {
            AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(host)
                .port(port)
                .timeout(Some(timeout))
                .build()
        };
        Ok(Self {
            transport: build(SEND_TIMEOUT),
            probe: build(PROBE_TIMEOUT),
            server: format!("{host}:{port}"),
            from,
        })
    }

    /// The message for `email`: its recipient, subject and text unchanged, from `EMAIL_FROM`.
    pub fn message(&self, email: &EmailDto) -> Result<Message, MailError> {
        let to = email.to.as_deref().ok_or(MailError::NoRecipient)?;
        let to: Mailbox = to
            .parse()
            .map_err(|_| MailError::InvalidRecipient(to.to_string()))?;
        let mut text = email.message.clone().ok_or(MailError::NoContent)?;
        // JavaMail ended a text's last line with a line break, whatever its transfer encoding,
        // so Mailpit shows `text\r\n`; an empty text stays empty.
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        let mut builder = Message::builder().from(self.from.clone()).to(to);
        if let Some(subject) = &email.subject {
            builder = builder.subject(subject);
        }
        Ok(builder.header(ContentType::TEXT_PLAIN).body(text)?)
    }

    /// Delivers `email`.
    pub async fn send(&self, email: &EmailDto) -> Result<(), MailError> {
        let message = self.message(email)?;
        self.transport
            .send(message)
            .await
            .map(drop)
            .map_err(|source| MailError::Smtp {
                server: self.server.clone(),
                source,
            })
    }

    /// Whether the SMTP server answers (connect and EHLO) within five seconds.
    pub async fn reachable(&self) -> bool {
        tokio::time::timeout(PROBE_TIMEOUT, self.probe.test_connection())
            .await
            .is_ok_and(|result| result.unwrap_or(false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mailer() -> Mailer {
        Mailer::new("localhost", 1025, "awesome@testing.com").unwrap()
    }

    fn email(to: &str, subject: Option<&str>, message: Option<&str>) -> EmailDto {
        EmailDto {
            to: Some(to.into()),
            subject: subject.map(Into::into),
            message: message.map(Into::into),
            template: None,
        }
    }

    fn formatted(message: &Message) -> String {
        String::from_utf8(message.formatted()).unwrap()
    }

    #[test]
    fn the_message_carries_the_producers_subject_and_text_unchanged() {
        let message = mailer()
            .message(&email(
                "user@example.test",
                Some("Password reset requested"),
                Some("Hi user,\n\nline\n"),
            ))
            .unwrap();
        let raw = formatted(&message);
        assert!(raw.contains("From: awesome@testing.com\r\n"), "{raw}");
        assert!(raw.contains("To: user@example.test\r\n"), "{raw}");
        assert!(
            raw.contains("Subject: Password reset requested\r\n"),
            "{raw}"
        );
        assert!(
            raw.contains("Content-Type: text/plain; charset=utf-8\r\n"),
            "{raw}"
        );
        assert!(raw.contains("Date: "), "{raw}");
        assert!(raw.ends_with("\r\n\r\nHi user,\r\n\r\nline\r\n"), "{raw}");
        let envelope = message.envelope();
        assert_eq!(envelope.from().unwrap().to_string(), "awesome@testing.com");
        assert_eq!(envelope.to()[0].to_string(), "user@example.test");
    }

    #[test]
    fn a_display_name_recipient_is_accepted() {
        let message = mailer()
            .message(&email("Jane Doe <jane@example.test>", Some("s"), Some("m")))
            .unwrap();
        assert!(formatted(&message).contains("To: \"Jane Doe\" <jane@example.test>\r\n"));
        assert_eq!(message.envelope().to()[0].to_string(), "jane@example.test");
    }

    #[test]
    fn non_ascii_subjects_are_encoded() {
        let message = mailer()
            .message(&email("u@example.test", Some("Zażółć ✓"), Some("Treść ✓")))
            .unwrap();
        let raw = formatted(&message);
        assert!(raw.contains("Subject: =?utf-8?b?"), "{raw}");
        assert!(
            !raw.contains("Treść"),
            "the body is transfer-encoded: {raw}"
        );
    }

    #[test]
    fn the_last_line_ends_with_a_line_break() {
        let mailer = mailer();
        let ends = |text: &str| {
            let message = mailer
                .message(&email("u@example.test", Some("s"), Some(text)))
                .unwrap();
            formatted(&message).ends_with("\r\n\r\nm\r\n")
        };
        assert!(ends("m"));
        assert!(ends("m\n"));
    }

    #[test]
    fn no_subject_means_no_subject_header_and_empty_text_is_allowed() {
        let message = mailer()
            .message(&email("u@example.test", None, Some("")))
            .unwrap();
        assert!(!formatted(&message).contains("Subject:"));
    }

    #[test]
    fn an_email_without_recipient_or_text_is_not_sent() {
        let mailer = mailer();
        let mut missing_to = email("x@example.test", Some("s"), Some("m"));
        missing_to.to = None;
        assert!(matches!(
            mailer.message(&missing_to),
            Err(MailError::NoRecipient)
        ));
        assert!(matches!(
            mailer.message(&email("u@example.test", Some("s"), None)),
            Err(MailError::NoContent)
        ));
    }

    #[test]
    fn recipients_that_are_not_one_address_are_rejected() {
        let mailer = mailer();
        for to in [
            "not an email",
            "a@example.test, b@example.test",
            "",
            "@example.test",
        ] {
            assert!(
                matches!(
                    mailer.message(&email(to, Some("s"), Some("m"))),
                    Err(MailError::InvalidRecipient(_))
                ),
                "{to:?}"
            );
        }
    }

    #[test]
    fn an_invalid_sender_is_a_configuration_error() {
        assert!(Mailer::new("localhost", 1025, "not an address").is_err());
        assert!(Mailer::new("localhost", 1025, "Shop <shop@example.test>").is_ok());
    }

    fn header_lines(raw: &str) -> Vec<&str> {
        raw.split("\r\n\r\n")
            .next()
            .unwrap()
            .split("\r\n")
            .collect()
    }

    #[test]
    fn a_line_break_in_the_subject_cannot_add_a_header() {
        let message = mailer()
            .message(&email(
                "u@example.test",
                Some("Hi\r\nBcc: evil@example.test"),
                Some("m"),
            ))
            .unwrap();
        let raw = formatted(&message);

        assert!(
            !header_lines(&raw)
                .iter()
                .any(|line| line.starts_with("Bcc:")),
            "{raw}"
        );
        assert_eq!(message.envelope().to().len(), 1);
    }

    #[test]
    fn ascii_text_is_sent_as_7bit_with_crlf_line_endings() {
        let message = mailer()
            .message(&email("u@example.test", Some("s"), Some("a\nb")))
            .unwrap();
        let raw = formatted(&message);

        assert!(raw.contains("Content-Transfer-Encoding: 7bit\r\n"), "{raw}");
        assert!(raw.ends_with("\r\n\r\na\r\nb\r\n"), "{raw}");
    }

    #[test]
    fn a_text_ending_in_crlf_gets_no_extra_line_break() {
        let message = mailer()
            .message(&email("u@example.test", Some("s"), Some("a\r\nb\r\n")))
            .unwrap();

        assert!(formatted(&message).ends_with("\r\n\r\na\r\nb\r\n"));
    }

    #[test]
    fn non_ascii_text_is_base64_and_decodes_to_the_original() {
        let message = mailer()
            .message(&email("u@example.test", Some("s"), Some("Treść ✓")))
            .unwrap();
        let raw = formatted(&message);

        assert!(
            raw.contains("Content-Transfer-Encoding: base64\r\n"),
            "{raw}"
        );
        // base64 of "Treść ✓\r\n".
        assert!(raw.ends_with("\r\n\r\nVHJlxZvEhyDinJMNCg=="), "{raw}");
    }

    #[test]
    fn long_lines_are_quoted_printable_and_wrapped() {
        let text = "y".repeat(1200);
        let message = mailer()
            .message(&email("u@example.test", Some("s"), Some(&text)))
            .unwrap();
        let raw = formatted(&message);
        let body = raw.split_once("\r\n\r\n").unwrap().1;

        assert!(
            raw.contains("Content-Transfer-Encoding: quoted-printable\r\n"),
            "{raw}"
        );
        assert!(body.split("\r\n").all(|line| line.len() <= 76), "{body}");
        assert_eq!(body.replace("=\r\n", "").trim_end(), text);
    }

    #[test]
    fn an_empty_text_stays_empty() {
        let message = mailer()
            .message(&email("u@example.test", Some("s"), Some("")))
            .unwrap();
        let raw = formatted(&message);

        assert_eq!(raw.split_once("\r\n\r\n").unwrap().1, "");
    }

    #[test]
    fn surrounding_whitespace_around_the_recipient_is_ignored() {
        let message = mailer()
            .message(&email("  u@example.test  ", Some("s"), Some("m")))
            .unwrap();

        assert_eq!(message.envelope().to()[0].to_string(), "u@example.test");
    }

    #[test]
    fn an_empty_subject_is_still_a_subject_header() {
        let message = mailer()
            .message(&email("u@example.test", Some(""), Some("m")))
            .unwrap();
        let raw = formatted(&message);

        assert!(
            header_lines(&raw)
                .iter()
                .any(|line| line.starts_with("Subject:")),
            "{raw}"
        );
    }

    #[test]
    fn the_sender_display_name_is_kept() {
        let mailer = Mailer::new("localhost", 1025, "Awesome Shop <shop@example.test>").unwrap();
        let message = mailer
            .message(&email("u@example.test", Some("s"), Some("m")))
            .unwrap();

        assert!(formatted(&message).contains("From: \"Awesome Shop\" <shop@example.test>\r\n"));
        assert_eq!(
            message.envelope().from().unwrap().to_string(),
            "shop@example.test"
        );
    }

    #[test]
    fn errors_quote_the_bad_value() {
        let error = mailer()
            .message(&email("nope", Some("s"), Some("m")))
            .unwrap_err();

        assert_eq!(error.to_string(), "Illegal address in string ``nope''");
        let config = Mailer::new("localhost", 1025, "nope").err().unwrap();
        assert!(
            config.starts_with("EMAIL_FROM is not an email address ('nope'): "),
            "{config}"
        );
    }
}
