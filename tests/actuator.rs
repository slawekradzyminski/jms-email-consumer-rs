//! The actuator endpoints on port 4002.

mod common;

use std::sync::Arc;
use std::time::{Instant, SystemTime};

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use jms_email_consumer_rs::http::{AppState, router};
use jms_email_consumer_rs::mailer::Mailer;
use jms_email_consumer_rs::metrics::Metrics;
use serde_json::{Value, json};
use tower::ServiceExt;

struct Answer {
    status: StatusCode,
    content_type: String,
    body: String,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

async fn get(state: &AppState, path: &str) -> Answer {
    let request = Request::get(path)
        .header(header::HOST, "consumer:4002")
        .body(Body::empty())
        .unwrap();
    let response = router(state.clone()).oneshot(request).await.unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map_or_else(String::new, |v| v.to_str().unwrap().to_string());
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    Answer {
        status,
        content_type,
        body: String::from_utf8(bytes.to_vec()).unwrap(),
    }
}

fn state(smtp_port: u16, connected: bool) -> AppState {
    let metrics = Arc::new(Metrics::new(SystemTime::now(), Instant::now(), 0.02));
    metrics.set_connected(connected);
    AppState {
        metrics,
        mailer: Arc::new(Mailer::new("127.0.0.1", smtp_port, "awesome@testing.com").unwrap()),
    }
}

/// A local port nothing listens on.
async fn closed_port() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

#[tokio::test]
async fn health_is_up_with_the_listener_attached_and_smtp_reachable() {
    let smtp = common::Smtp::start().await;
    let answer = get(&state(smtp.port, true), "/actuator/health").await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(
        answer.content_type,
        "application/vnd.spring-boot.actuator.v3+json"
    );
    assert_eq!(
        answer.body,
        r#"{"groups":["liveness","readiness"],"status":"UP"}"#
    );
    assert!(smtp.received().is_empty(), "the probe sends no email");
}

#[tokio::test]
async fn health_is_down_without_the_broker_or_the_smtp_server() {
    let smtp = common::Smtp::start().await;
    let detached = get(&state(smtp.port, false), "/actuator/health").await;
    assert_eq!(detached.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        detached.json(),
        json!({"groups": ["liveness", "readiness"], "status": "DOWN"})
    );
    let no_smtp = get(&state(closed_port().await, true), "/actuator/health").await;
    assert_eq!(no_smtp.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(no_smtp.json()["status"], "DOWN");
}

#[tokio::test]
async fn probe_groups_report_the_application_only() {
    let state = state(closed_port().await, false);
    for group in ["liveness", "readiness"] {
        let answer = get(&state, &format!("/actuator/health/{group}")).await;
        assert_eq!(answer.status, StatusCode::OK, "{group}");
        assert_eq!(answer.body, r#"{"status":"UP"}"#);
    }
    let unknown = get(&state, "/actuator/health/db").await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(unknown.body, "");
}

#[tokio::test]
async fn prometheus_serves_the_text_format() {
    let answer = get(&state(closed_port().await, true), "/actuator/prometheus").await;
    assert_eq!(answer.status, StatusCode::OK);
    assert_eq!(
        answer.content_type,
        "text/plain;version=0.0.4;charset=utf-8"
    );
    for name in [
        "application_ready_time_seconds ",
        "application_started_time_seconds ",
        "process_uptime_seconds ",
        "consumer_broker_connected 1",
        "consumer_emails_sent_total{template=\"GENERIC\"} 0",
    ] {
        assert!(
            answer.body.lines().any(|line| line.starts_with(name)),
            "{name} in\n{}",
            answer.body
        );
    }
}

#[tokio::test]
async fn the_discovery_page_links_the_exposed_endpoints() {
    let answer = get(&state(closed_port().await, true), "/actuator").await;
    assert_eq!(answer.status, StatusCode::OK);
    let links = &answer.json()["_links"];
    assert_eq!(links["self"]["href"], "http://consumer:4002/actuator");
    assert_eq!(
        links["health"]["href"],
        "http://consumer:4002/actuator/health"
    );
    assert_eq!(links["health-path"]["templated"], true);
    assert_eq!(
        links["prometheus"]["href"],
        "http://consumer:4002/actuator/prometheus"
    );
}

#[tokio::test]
async fn unknown_paths_answer_the_actuator_404_body() {
    let answer = get(&state(closed_port().await, true), "/actuator/env").await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    let body = answer.json();
    assert_eq!(body["status"], 404);
    assert_eq!(body["error"], "Not Found");
    assert_eq!(body["path"], "/actuator/env");
}

async fn get_with_host(state: &AppState, path: &str, host: Option<&str>) -> Answer {
    let mut request = Request::get(path);
    if let Some(host) = host {
        request = request.header(header::HOST, host);
    }
    let response = router(state.clone())
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    Answer {
        status,
        content_type: String::new(),
        body: String::from_utf8(bytes.to_vec()).unwrap(),
    }
}

#[tokio::test]
async fn the_discovery_page_falls_back_to_localhost_for_a_missing_or_odd_host() {
    let state = state(closed_port().await, true);
    for host in [None, Some(""), Some("evil host")] {
        let answer = get_with_host(&state, "/actuator", host).await;
        assert_eq!(
            answer.json()["_links"]["self"]["href"],
            "http://localhost/actuator",
            "{host:?}"
        );
    }
}

#[tokio::test]
async fn health_is_down_while_detached_even_with_smtp_unreachable() {
    let answer = get(&state(closed_port().await, false), "/actuator/health").await;

    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer.json()["status"], "DOWN");
}

#[tokio::test]
async fn nested_probe_group_paths_are_unknown() {
    let answer = get(
        &state(closed_port().await, true),
        "/actuator/health/liveness/extra",
    )
    .await;

    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    assert_eq!(answer.body, "");
}

#[tokio::test]
async fn the_root_path_answers_the_404_body() {
    let answer = get(&state(closed_port().await, true), "/").await;

    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    assert_eq!(answer.content_type, "application/json");
    assert_eq!(answer.json()["path"], "/");
}
