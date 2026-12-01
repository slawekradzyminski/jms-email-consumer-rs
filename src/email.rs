//! The email message contract shared with the producers (the backend and notification-service):
//! a JSON text message on the `email` queue whose `_awesome_` property names the payload type.
//!
//! The payload is bound as the Java consumer's Jackson converter bound `EmailDto`: unknown fields
//! are ignored, `null` and absent fields are `None`, scalar values of text fields are taken as
//! their text (`5` → `"5"`), and an object or array where text is expected fails the message.
//! The backend renders every subject and body; `template` is only metadata for the log, and a
//! template name this consumer does not know is bound as `GENERIC`.

use serde_json::{Map, Value};

/// The JMS property carrying the payload type id.
pub const TYPE_ID_PROPERTY: &str = "_awesome_";

/// The type ids the Java consumer resolved to `EmailDto`: its two explicit mappings and the
/// class name the backend sends.
pub const TYPE_IDS: [&str; 3] = [
    "EmailDTO",
    "com.awesome.testing.dto.email.EmailDTO",
    "com.awesome.testing.dto.email.EmailDto",
];

/// `EmailTemplate` of the Java consumer, in declaration order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Template {
    Generic,
    PasswordResetRequested,
    PasswordResetConfirmed,
    BackInStock,
    OrderShipped,
    OrderDelivered,
    ReturnUpdated,
}

impl Template {
    pub const ALL: [Template; 7] = [
        Template::Generic,
        Template::PasswordResetRequested,
        Template::PasswordResetConfirmed,
        Template::BackInStock,
        Template::OrderShipped,
        Template::OrderDelivered,
        Template::ReturnUpdated,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Template::Generic => "GENERIC",
            Template::PasswordResetRequested => "PASSWORD_RESET_REQUESTED",
            Template::PasswordResetConfirmed => "PASSWORD_RESET_CONFIRMED",
            Template::BackInStock => "BACK_IN_STOCK",
            Template::OrderShipped => "ORDER_SHIPPED",
            Template::OrderDelivered => "ORDER_DELIVERED",
            Template::ReturnUpdated => "RETURN_UPDATED",
        }
    }

    /// `EmailTemplate.fromValue`: the exact constant name, anything else is `GENERIC`, so a newer
    /// producer cannot poison the queue.
    pub fn from_value(value: &str) -> Template {
        Template::ALL
            .into_iter()
            .find(|template| template.name() == value)
            .unwrap_or(Template::Generic)
    }
}

/// `EmailDto` (its `properties` are checked for shape but not kept: nothing reads them).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EmailDto {
    pub to: Option<String>,
    pub subject: Option<String>,
    pub message: Option<String>,
    pub template: Option<Template>,
}

impl EmailDto {
    /// The template as the log line names it (`null` when absent, as Java printed it).
    pub fn template_name(&self) -> &'static str {
        self.template.map_or("null", Template::name)
    }
}

/// Why a message cannot be turned into an email. Each one fails the delivery attempt.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("Could not find type id property [{TYPE_ID_PROPERTY}] on the message")]
    MissingTypeId,
    #[error("Failed to resolve type id [{0}]")]
    UnknownTypeId(String),
    #[error("The message body is not text")]
    NotText,
    #[error("The message body is not JSON: {0}")]
    NotJson(String),
    #[error("Cannot bind EmailDto from {0}")]
    NotAnObject(&'static str),
    #[error("Cannot bind EmailDto.{field} from {found}")]
    Field {
        field: &'static str,
        found: &'static str,
    },
}

/// Binds a message: its `_awesome_` type id and its text body.
pub fn decode(type_id: Option<&str>, body: &str) -> Result<EmailDto, DecodeError> {
    let type_id = type_id.ok_or(DecodeError::MissingTypeId)?;
    if !TYPE_IDS.contains(&type_id) {
        return Err(DecodeError::UnknownTypeId(type_id.to_string()));
    }
    let value: Value =
        serde_json::from_str(body).map_err(|e| DecodeError::NotJson(e.to_string()))?;
    let Value::Object(object) = value else {
        return Err(DecodeError::NotAnObject(kind(&value)));
    };
    check_properties(&object)?;
    Ok(EmailDto {
        to: text(&object, "to")?,
        subject: text(&object, "subject")?,
        message: text(&object, "message")?,
        template: text(&object, "template")?.map(|name| Template::from_value(&name)),
    })
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

/// A `String` field as Jackson binds it: scalars as their text, objects and arrays rejected.
fn scalar_text(field: &'static str, value: &Value) -> Result<Option<String>, DecodeError> {
    match value {
        Value::Null => Ok(None),
        Value::String(text) => Ok(Some(text.clone())),
        Value::Bool(flag) => Ok(Some(flag.to_string())),
        Value::Number(number) => Ok(Some(number.to_string())),
        Value::Array(_) | Value::Object(_) => Err(DecodeError::Field {
            field,
            found: kind(value),
        }),
    }
}

fn text(object: &Map<String, Value>, field: &'static str) -> Result<Option<String>, DecodeError> {
    object
        .get(field)
        .map_or(Ok(None), |value| scalar_text(field, value))
}

/// `properties` is a `Map<String, String>`: `null`, or an object of scalar values.
fn check_properties(object: &Map<String, Value>) -> Result<(), DecodeError> {
    match object.get("properties") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Object(properties)) => properties
            .values()
            .try_for_each(|value| scalar_text("properties", value).map(drop)),
        Some(other) => Err(DecodeError::Field {
            field: "properties",
            found: kind(other),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DTO: Option<&str> = Some("EmailDTO");

    /// The producer contract fixture of the backend and the Java consumer, byte-identical.
    const FIXTURE: &str = include_str!("../tests/fixtures/email-jms-contract.json");

    fn contract() -> (String, String, String) {
        let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
        (
            fixture["destination"].as_str().unwrap().to_string(),
            fixture["typeId"].as_str().unwrap().to_string(),
            fixture["payload"].to_string(),
        )
    }

    #[test]
    fn binds_the_producer_contract_fixture() {
        let (destination, type_id, payload) = contract();
        assert_eq!(destination, "email");
        assert_eq!(
            decode(Some(&type_id), &payload).unwrap(),
            EmailDto {
                to: Some("contract.user@example.com".into()),
                subject: Some("Contract subject".into()),
                message: Some("Contract message".into()),
                template: Some(Template::PasswordResetRequested),
            }
        );
        for type_id in TYPE_IDS {
            assert!(decode(Some(type_id), &payload).is_ok(), "{type_id}");
        }
    }

    #[test]
    fn a_missing_or_unknown_type_id_fails_the_message() {
        assert_eq!(decode(None, &contract().2), Err(DecodeError::MissingTypeId));
        assert_eq!(
            decode(Some("Foo"), &contract().2),
            Err(DecodeError::UnknownTypeId("Foo".into()))
        );
        // Type ids are class names: case matters.
        assert!(decode(Some("emaildto"), &contract().2).is_err());
    }

    #[test]
    fn every_template_name_round_trips_and_unknown_names_are_generic() {
        for template in Template::ALL {
            assert_eq!(Template::from_value(template.name()), template);
        }
        assert_eq!(Template::from_value("NOT_A_TEMPLATE"), Template::Generic);
        assert_eq!(Template::from_value("generic"), Template::Generic);
        assert_eq!(Template::from_value("order_shipped"), Template::Generic);
        let email = decode(DTO, r#"{"to":"a@b.test","template":"PAYMENT_RECEIVED"}"#).unwrap();
        assert_eq!(email.template, Some(Template::Generic));
    }

    #[test]
    fn absent_and_null_fields_are_none_and_unknown_fields_are_ignored() {
        let email = decode(
            DTO,
            r#"{"to":"a@b.test","template":null,"extra":{"x":[1]}}"#,
        )
        .unwrap();
        assert_eq!(
            email,
            EmailDto {
                to: Some("a@b.test".into()),
                ..EmailDto::default()
            }
        );
        assert_eq!(email.template_name(), "null");
        assert_eq!(decode(DTO, "{}").unwrap(), EmailDto::default());
    }

    #[test]
    fn scalar_values_of_text_fields_are_taken_as_text() {
        let email = decode(DTO, r#"{"subject":5,"message":true,"template":3,"to":1.5}"#).unwrap();
        assert_eq!(email.subject.as_deref(), Some("5"));
        assert_eq!(email.message.as_deref(), Some("true"));
        assert_eq!(email.to.as_deref(), Some("1.5"));
        assert_eq!(email.template, Some(Template::Generic));
        let props = r#"{"properties":{"expiresInMinutes":15,"flag":false,"none":null}}"#;
        assert!(decode(DTO, props).is_ok());
    }

    #[test]
    fn structured_values_where_text_is_expected_fail_the_message() {
        for (body, field) in [
            (r#"{"subject":{}}"#, "subject"),
            (r#"{"to":["a@b.test"]}"#, "to"),
            (r#"{"template":{"name":"GENERIC"}}"#, "template"),
            (r#"{"properties":"x"}"#, "properties"),
            (r#"{"properties":[]}"#, "properties"),
            (r#"{"properties":{"a":{"b":1}}}"#, "properties"),
        ] {
            match decode(DTO, body) {
                Err(DecodeError::Field { field: failed, .. }) => {
                    assert_eq!(failed, field, "{body}");
                }
                other => panic!("{body} should fail on {field}, got {other:?}"),
            }
        }
    }

    #[test]
    fn bodies_that_are_not_a_json_object_fail_the_message() {
        assert!(matches!(
            decode(DTO, "not json"),
            Err(DecodeError::NotJson(_))
        ));
        assert!(matches!(decode(DTO, ""), Err(DecodeError::NotJson(_))));
        assert_eq!(decode(DTO, "null"), Err(DecodeError::NotAnObject("null")));
        assert_eq!(
            decode(DTO, r#"["array"]"#),
            Err(DecodeError::NotAnObject("an array"))
        );
        assert_eq!(
            decode(DTO, r#""text""#),
            Err(DecodeError::NotAnObject("a string"))
        );
    }

    #[test]
    fn errors_name_the_cause() {
        assert_eq!(
            DecodeError::MissingTypeId.to_string(),
            "Could not find type id property [_awesome_] on the message"
        );
        assert_eq!(
            DecodeError::UnknownTypeId("Foo".into()).to_string(),
            "Failed to resolve type id [Foo]"
        );
    }
}
