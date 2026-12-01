//! The actuator endpoints the stacks use on port 4002: `/actuator/health` (the
//! watchdog's probe), its `liveness` and `readiness` groups, the Prometheus scrape and the
//! discovery page.
//!
//! Health is `UP` (200) while the listener is attached to its queue and the SMTP server answers,
//! `DOWN` (503) otherwise. Paths, bodies and media types follow the actuator contract that
//! watchdogs and scrapers already expect.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::Response;
use axum::routing::get;
use serde_json::{Value, json};

use crate::mailer::Mailer;
use crate::metrics::Metrics;

const ACTUATOR_JSON: &str = "application/vnd.spring-boot.actuator.v3+json";
const PROMETHEUS_TEXT: &str = "text/plain;version=0.0.4;charset=utf-8";

#[derive(Clone)]
pub struct AppState {
    pub metrics: Arc<Metrics>,
    pub mailer: Arc<Mailer>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/actuator", get(index))
        .route("/actuator/health", get(health))
        .route("/actuator/health/{*group}", get(health_group))
        .route("/actuator/prometheus", get(prometheus))
        .fallback(not_found)
        .with_state(state)
}

fn respond(status: StatusCode, content_type: &'static str, body: String) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

async fn health(State(state): State<AppState>) -> Response {
    let up = state.metrics.connected() && state.mailer.reachable().await;
    let (status, text) = if up {
        (StatusCode::OK, "UP")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "DOWN")
    };
    respond(
        status,
        ACTUATOR_JSON,
        json!({"groups": ["liveness", "readiness"], "status": text}).to_string(),
    )
}

async fn health_group(Path(group): Path<String>) -> Response {
    match group.as_str() {
        // The probe groups report the process only, not its dependencies.
        "liveness" | "readiness" => respond(
            StatusCode::OK,
            ACTUATOR_JSON,
            json!({"status": "UP"}).to_string(),
        ),
        _ => {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::NOT_FOUND;
            response
        }
    }
}

async fn prometheus(State(state): State<AppState>) -> Response {
    respond(StatusCode::OK, PROMETHEUS_TEXT, state.metrics.render())
}

async fn index(headers: HeaderMap) -> Response {
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .filter(|host| !host.is_empty() && host.chars().all(|c| c.is_ascii_graphic()))
        .unwrap_or("localhost");
    let base = format!("http://{host}/actuator");
    let link = |href: String, templated: bool| json!({"href": href, "templated": templated});
    let body = json!({"_links": {
        "self": link(base.clone(), false),
        "health": link(format!("{base}/health"), false),
        "health-path": link(format!("{base}/health/{{*path}}"), true),
        "prometheus": link(format!("{base}/prometheus"), false),
    }});
    respond(StatusCode::OK, ACTUATOR_JSON, body.to_string())
}

/// The actuator-style error body for an unknown path.
async fn not_found(uri: Uri) -> Response {
    let body: Value = json!({
        "timestamp": crate::clock::now(),
        "status": 404,
        "error": "Not Found",
        "path": uri.path(),
    });
    respond(StatusCode::NOT_FOUND, "application/json", body.to_string())
}
