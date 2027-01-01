//! Routes of the agent runs: report, read, follow and stop.
//!
//! Reports change only what the page shows.  Nothing here approves,
//! schedules or starts work, and a stop is a request that the sender of the
//! run reads in the answer to its next report.

use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::sse::{Event, KeepAlive, Sse},
    routing::{get, post},
};
use futures::stream;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast};
use uuid::Uuid;

use crate::{
    agent_runs::{
        AgentRun, EventReport, NewAgentRun, OpenRun, RecordEvents, RunView, SNAPSHOT_SCHEMA,
        SnapshotWindow,
    },
    auth::Caller,
    error::{ApiError, ApiResult},
    models::now_utc,
    service::ConductorService,
};

const MAX_RUNS_LISTED: usize = 200;
const MAX_EVENTS_LISTED: usize = 5_000;

/// Hands stored changes to the open streams, in the order in which they
/// were stored.
#[derive(Clone)]
pub struct AgentFeed {
    updates: broadcast::Sender<Arc<str>>,
    /// Held from storing a change to sending it, so that a reader sees the
    /// revisions of a run in order.
    order: Arc<Mutex<()>>,
}

impl Default for AgentFeed {
    fn default() -> Self {
        Self {
            updates: broadcast::channel(256).0,
            order: Arc::default(),
        }
    }
}

impl AgentFeed {
    fn send(&self, update: &RunView) {
        // No reader is not an error: the change is stored.
        if let Ok(text) = serde_json::to_string(update) {
            let _ = self.updates.send(text.into());
        }
    }
}

pub fn routes() -> Router<ConductorService> {
    Router::new()
        .route("/api/v1/agents", get(snapshot))
        .route("/api/v1/agents/stream", get(stream_agents))
        .route("/api/v1/agent-runs", get(list_runs).post(open_run))
        .route("/api/v1/agent-runs/stop-all", post(stop_all))
        .route("/api/v1/agent-runs/{id}", get(get_run))
        .route(
            "/api/v1/agent-runs/{id}/events",
            get(list_events).post(report_events),
        )
        .route("/api/v1/agent-runs/{id}/finish", post(finish_run))
        .route("/api/v1/agent-runs/{id}/stop", post(stop_run))
}

fn principal(caller: &Caller) -> String {
    match caller {
        Caller::Admin => "admin".to_string(),
        Caller::Customers(principal) => principal.source(),
        Caller::InsecureDev => "insecure-dev".to_string(),
        Caller::OpenRead => "anonymous".to_string(),
    }
}

fn not_yours() -> ApiError {
    ApiError::forbidden("this run was opened by another identity, and only that one may report it")
}

/// The whole run after a change that is not a report.
async fn publish_run(service: &ConductorService, run: &AgentRun) -> ApiResult<()> {
    if let Some(view) = service.repository.agent_run(run.run_id).await? {
        service.agent_feed.send(&view);
    }
    Ok(())
}

async fn open_run(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Json(request): Json<NewAgentRun>,
) -> ApiResult<(StatusCode, Json<AgentRun>)> {
    let caller = service.authorize_agent_report(&headers).await?;
    let run = request
        .into_run(&principal(&caller), now_utc())
        .map_err(ApiError::bad_request)?;
    if let Some(id) = run.work_item_id
        && service.repository.get_work_item(id).await?.is_none()
    {
        return Err(ApiError::bad_request("work_item_id names no work item"));
    }
    let _order = service.agent_feed.order.lock().await;
    let (status, run) = match service.repository.open_agent_run(&run).await? {
        OpenRun::Opened(run) => (StatusCode::CREATED, run),
        OpenRun::Existing(run) => (StatusCode::OK, run),
        OpenRun::NotYours => return Err(not_yours()),
    };
    publish_run(&service, &run).await?;
    Ok((status, Json(run)))
}

async fn report_events(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(report): Json<EventReport>,
) -> ApiResult<Json<Value>> {
    let caller = service.authorize_agent_report(&headers).await?;
    let now = now_utc();
    report.validate(now).map_err(ApiError::bad_request)?;
    let _order = service.agent_feed.order.lock().await;
    match service
        .repository
        .record_agent_events(id, &principal(&caller), &report.events, now)
        .await?
    {
        RecordEvents::Stored {
            update,
            accepted,
            duplicates,
        } => {
            if accepted > 0 {
                service.agent_feed.send(&update);
            }
            Ok(Json(json!({
                "accepted": accepted,
                "duplicates": duplicates,
                "stop_requested": update.run.stop_requested_at.is_some(),
            })))
        }
        RecordEvents::NotFound => Err(ApiError::not_found("agent run not found")),
        RecordEvents::NotYours => Err(not_yours()),
        // 409 is about one event of the report, which the sender can leave
        // out; 410 is about the whole run.
        RecordEvents::Ended => Err(ApiError::new(StatusCode::GONE, "this run has ended")),
        RecordEvents::Refused(reason) => Err(ApiError::conflict(reason)),
    }
}

async fn finish_run(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<AgentRun>> {
    let caller = service.authorize_agent_report(&headers).await?;
    let _order = service.agent_feed.order.lock().await;
    let run = service
        .repository
        .finish_agent_run(id, &principal(&caller), now_utc())
        .await?
        .ok_or_else(|| ApiError::not_found("no such run of this identity"))?;
    publish_run(&service, &run).await?;
    Ok(Json(run))
}

async fn request_stop(
    service: &ConductorService,
    headers: &HeaderMap,
    id: Option<Uuid>,
) -> ApiResult<Vec<AgentRun>> {
    let caller = service.authorize_admin(headers).await?;
    let _order = service.agent_feed.order.lock().await;
    let asked = service
        .repository
        .request_agent_stop(id, &principal(&caller), now_utc())
        .await?;
    for run in &asked {
        publish_run(service, run).await?;
    }
    Ok(asked)
}

async fn stop_all(
    State(service): State<ConductorService>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    let asked = request_stop(&service, &headers, None).await?;
    Ok(Json(json!({
        "stop_requested": asked.iter().map(|run| run.run_id).collect::<Vec<_>>(),
    })))
}

async fn stop_run(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<AgentRun>> {
    if let Some(run) = request_stop(&service, &headers, Some(id)).await?.pop() {
        return Ok(Json(run));
    }
    let run = service
        .repository
        .agent_run(id)
        .await?
        .ok_or_else(|| ApiError::not_found("agent run not found"))?
        .run;
    // A second request is not an error; a run nobody can stop is.
    if run.stop_requested_at.is_some() {
        Ok(Json(run))
    } else if run.ended_at.is_some() {
        Err(ApiError::conflict("this run has ended"))
    } else {
        Err(ApiError::conflict(
            "this run is only observed and cannot be stopped from here",
        ))
    }
}

#[derive(Debug, Default, Deserialize)]
struct SnapshotQuery {
    window: Option<SnapshotWindow>,
}

impl SnapshotQuery {
    fn window(&self) -> SnapshotWindow {
        self.window.unwrap_or(SnapshotWindow::QuarterHour)
    }
}

async fn snapshot_value(
    service: &ConductorService,
    window: SnapshotWindow,
) -> anyhow::Result<Value> {
    let now = now_utc();
    Ok(json!({
        "schema": SNAPSHOT_SCHEMA,
        "at": now,
        "window": window,
        "window_seconds": window.seconds(),
        "runs": service.repository.agent_snapshot(now, window).await?,
    }))
}

async fn snapshot(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Query(query): Query<SnapshotQuery>,
) -> ApiResult<Json<Value>> {
    service.authorize_read(&headers).await?;
    Ok(Json(snapshot_value(&service, query.window()).await?))
}

/// Server-sent events: one `snapshot`, then an `update` for every change.
/// A reader that falls behind gets a new `snapshot`, never a silent gap.
/// The token is read from the header only, and the right to read is checked
/// again while the stream is open: a right that was withdrawn ends it.
async fn stream_agents(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Query(query): Query<SnapshotQuery>,
) -> ApiResult<Sse<impl futures::Stream<Item = Result<Event, Infallible>>>> {
    service.authorize_read(&headers).await?;
    // Listen first, read second: a change stored in between arrives twice
    // (the reader skips it by its revision) but is never lost.
    let receiver = service.agent_feed.updates.subscribe();
    let shutdown = service.subscribe_shutdown();
    let window = query.window();
    // As often as a right is asked for anew on the other routes.
    let period = Duration::from_secs(service.config.security.customers_cache_ttl_seconds.max(1));
    let mut recheck = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    recheck.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let access = (headers, recheck);
    let stream = stream::unfold(
        (service, receiver, shutdown, access, true),
        move |(service, mut receiver, mut shutdown, mut access, mut behind)| async move {
            loop {
                if behind {
                    // Whatever is waiting is part of the snapshot.
                    receiver = receiver.resubscribe();
                    match snapshot_value(&service, window).await {
                        Ok(value) => {
                            let event = Event::default().event("snapshot").data(value.to_string());
                            return Some((Ok(event), (service, receiver, shutdown, access, false)));
                        }
                        Err(error) => {
                            tracing::warn!(error = %error, "agent snapshot failed; closing the stream");
                            return None;
                        }
                    }
                }
                let received = tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|stopping| *stopping) => return None,
                    _ = access.1.tick() => None,
                    received = receiver.recv() => Some(received),
                };
                let Some(received) = received else {
                    if service.authorize_read(&access.0).await.is_err() {
                        return None;
                    }
                    continue;
                };
                match received {
                    Ok(text) => {
                        let event = Event::default().event("update").data(&*text);
                        return Some((Ok(event), (service, receiver, shutdown, access, false)));
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => behind = true,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        },
    );
    Ok(Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    ))
}

#[derive(Debug, Default, Deserialize)]
struct PageQuery {
    limit: Option<usize>,
    #[serde(default)]
    after: i64,
}

async fn list_runs(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Query(query): Query<PageQuery>,
) -> ApiResult<Json<Value>> {
    service.authorize_read(&headers).await?;
    let limit = query.limit.unwrap_or(50).clamp(1, MAX_RUNS_LISTED);
    let runs = service.repository.list_agent_runs(limit).await?;
    Ok(Json(json!({"runs": runs})))
}

async fn get_run(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<RunView>> {
    service.authorize_read(&headers).await?;
    service
        .repository
        .agent_run(id)
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::not_found("agent run not found"))
}

/// The events of one run in the order in which they were stored, in pages:
/// `next` goes into `after` and is absent on the last page.
async fn list_events(
    State(service): State<ConductorService>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Query(query): Query<PageQuery>,
) -> ApiResult<Json<Value>> {
    service.authorize_read(&headers).await?;
    let limit = query.limit.unwrap_or(1_000).clamp(1, MAX_EVENTS_LISTED);
    let events = service
        .repository
        .list_agent_events(id, query.after, limit)
        .await?;
    let next = (events.len() == limit)
        .then(|| events.last().map(|stored| stored.position))
        .flatten();
    Ok(Json(json!({"events": events, "next": next})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_runs::tests::{check, event, task},
        agent_runs::{AgentEvent, EVENT_SCHEMA, EventKind, MessageKind, TaskState},
        app::build_router,
        challenges::Verdict,
        config::ConductorConfig,
        integrations::build_http_client,
        storage::memory::MemoryRepository,
    };
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use futures::StreamExt;
    use tower::util::ServiceExt;

    type Gone = Arc<std::sync::Mutex<Vec<String>>>;

    /// Customers stand-in: the bearer `<user>.<level>` is that user with
    /// that Conductor level, until the user is among the `gone`.
    async fn customers(gone: Gone) -> String {
        let app = Router::new().route(
            "/api/session",
            get(move |headers: HeaderMap| async move {
                let token = crate::auth::bearer_token(&headers)
                    .unwrap_or_default()
                    .to_string();
                let (user, level) = token.split_once('.').unwrap_or(("", ""));
                let gone = gone.lock().expect("lock").iter().any(|name| name == user);
                Json(json!({
                    "authenticated": !user.is_empty() && !gone,
                    "user": user,
                    "identity_type": "service_account",
                    "service_access": {"conductor": {"access_level": level}},
                }))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("customers") });
        format!("http://{address}/api/session")
    }

    async fn app() -> (Router, ConductorService) {
        app_with(Gone::default(), 30).await
    }

    async fn app_with(gone: Gone, cache_seconds: u64) -> (Router, ConductorService) {
        let mut config = ConductorConfig::default();
        config.security.admin_token = Some("admin-token".to_string());
        config.security.allow_dashboard_without_token = false;
        config.security.customers_session_url = Some(customers(gone).await);
        config.security.customers_cache_ttl_seconds = cache_seconds;
        config.security.agent_report_only_principals = vec!["reporter".to_string()];
        config.security.challenge_ledger_only_principals = vec!["ledger".to_string()];
        config.normalize().expect("config");
        let service = ConductorService::new(
            config,
            Arc::new(MemoryRepository::new()),
            build_http_client(2).expect("client"),
        );
        (build_router(service.clone()), service)
    }

    async fn send(
        app: &Router,
        method: &str,
        uri: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let request = match body {
            Some(body) => request
                .header("content-type", "application/json")
                .body(Body::from(body.to_string())),
            None => request.body(Body::empty()),
        }
        .expect("request");
        let response = app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    fn new_run(id: Uuid, stoppable: bool) -> Value {
        json!({"run_id": id, "label": "test-run", "source": "test", "mode": "lab",
               "stoppable": stoppable})
    }

    fn message() -> AgentEvent {
        AgentEvent {
            at: now_utc(),
            to_agent_id: Some("a2".to_string()),
            message_kind: Some(MessageKind::Message),
            ..event(EventKind::MessageSent, "a1", 0)
        }
    }

    fn report(events: &[AgentEvent]) -> Value {
        json!({"schema": EVENT_SCHEMA, "events": events})
    }

    /// Every route against every kind of caller.
    #[tokio::test]
    async fn each_route_admits_exactly_its_callers() {
        let (app, _service) = app().await;
        let owned = Uuid::new_v4();
        for (reporter, id) in [("reporter.use", owned), ("worker.use", Uuid::new_v4())] {
            let (status, run) = send(
                &app,
                "POST",
                "/api/v1/agent-runs",
                Some(reporter),
                Some(new_run(id, true)),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "{run}");
        }
        let events = format!("/api/v1/agent-runs/{owned}/events");
        let stop = format!("/api/v1/agent-runs/{owned}/stop");
        let one = format!("/api/v1/agent-runs/{owned}");
        let callers = [
            None,
            Some("nobody"),
            Some("someone.none"),
            Some("ledger.control"),
            Some("reporter.observe"),
            Some("reporter.use"),
            Some("viewer.observe"),
            Some("worker.use"),
            Some("owner.control"),
            Some("admin-token"),
        ];
        // For each caller above: 401, 403 or admitted ("ok").
        let table: [(&str, &str, [u16; 10]); 10] = [
            (
                "GET",
                "/api/v1/agents",
                [401, 401, 403, 403, 403, 403, 200, 200, 200, 200],
            ),
            (
                "GET",
                "/api/v1/agents/stream",
                [401, 401, 403, 403, 403, 403, 200, 200, 200, 200],
            ),
            (
                "GET",
                "/api/v1/agent-runs",
                [401, 401, 403, 403, 403, 403, 200, 200, 200, 200],
            ),
            (
                "GET",
                &one,
                [401, 401, 403, 403, 403, 403, 200, 200, 200, 200],
            ),
            (
                "GET",
                &events,
                [401, 401, 403, 403, 403, 403, 200, 200, 200, 200],
            ),
            (
                "POST",
                "/api/v1/agent-runs",
                [401, 401, 403, 403, 403, 201, 403, 201, 201, 201],
            ),
            // Only the identity that opened the run, not even the admin.
            (
                "POST",
                &events,
                [401, 401, 403, 403, 403, 200, 403, 403, 403, 403],
            ),
            (
                "POST",
                &stop,
                [401, 401, 403, 403, 403, 403, 403, 403, 200, 200],
            ),
            (
                "POST",
                "/api/v1/agent-runs/stop-all",
                [401, 401, 403, 403, 403, 403, 403, 403, 200, 200],
            ),
            (
                "GET",
                "/api/v1/work-items",
                [401, 401, 403, 403, 403, 403, 200, 200, 200, 200],
            ),
        ];
        for (method, uri, expected) in table {
            for (caller, expected) in callers.iter().zip(expected) {
                let body = match (method, uri) {
                    ("POST", "/api/v1/agent-runs") => Some(new_run(Uuid::new_v4(), true)),
                    ("POST", uri) if uri == events => Some(report(&[message()])),
                    _ => None,
                };
                // The stream does not end; its status is enough.
                let status = if uri.ends_with("/stream") {
                    let mut request = Request::builder().uri(uri);
                    if let Some(token) = caller {
                        request = request.header("authorization", format!("Bearer {token}"));
                    }
                    app.clone()
                        .oneshot(request.body(Body::empty()).expect("request"))
                        .await
                        .expect("response")
                        .status()
                } else {
                    send(&app, method, uri, *caller, body).await.0
                };
                assert_eq!(status.as_u16(), expected, "{method} {uri} as {caller:?}");
            }
        }
        // The stream takes no token from the address.
        let (status, _) = send(
            &app,
            "GET",
            "/api/v1/agents/stream?token=admin-token",
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn bad_reports_are_refused_and_repeats_are_harmless() {
        let (app, _service) = app().await;
        let id = Uuid::new_v4();
        let uri = format!("/api/v1/agent-runs/{id}/events");
        let post = |uri: String, body: Value| {
            let app = app.clone();
            async move { send(&app, "POST", &uri, Some("worker.use"), Some(body)).await }
        };
        let (status, _) = post(uri.clone(), report(&[message()])).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        for bad in [
            json!({"run_id": id, "label": "two words", "source": "test", "mode": "lab"}),
            json!({"run_id": id, "label": "l", "source": "a/b", "mode": "lab"}),
            json!({"run_id": id, "label": "l", "source": "s", "mode": "lab",
                   "work_item_id": Uuid::new_v4()}),
        ] {
            let (status, _) = post("/api/v1/agent-runs".to_string(), bad.clone()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
        }
        let (status, _) = post("/api/v1/agent-runs".to_string(), new_run(id, true)).await;
        assert_eq!(status, StatusCode::CREATED);

        let good = report(&[message()]);
        let mut with_text = good.clone();
        with_text["events"][0]["text"] = json!("hello");
        let (status, _) = post(uri.clone(), with_text).await;
        assert!(status.is_client_error(), "{status}");
        let mut with_path = good.clone();
        with_path["events"][0]["to_agent_id"] = json!("/home/someone");
        let (status, answer) = post(uri.clone(), with_path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!answer.to_string().contains("someone"), "{answer}");

        for (accepted, duplicates) in [(1, 0), (0, 1)] {
            let (status, answer) = post(uri.clone(), good.clone()).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                answer,
                json!({"accepted": accepted, "duplicates": duplicates, "stop_requested": false})
            );
        }
        // The sender learns of a stop from the answer to its next report.
        let stop = format!("/api/v1/agent-runs/{id}/stop");
        let (status, _) = send(&app, "POST", &stop, Some("owner.control"), None).await;
        assert_eq!(status, StatusCode::OK);
        let (_, answer) = post(uri.clone(), report(&[message()])).await;
        assert_eq!(answer["stop_requested"], true);

        let finish = format!("/api/v1/agent-runs/{id}/finish");
        let (status, _) = send(&app, "POST", &finish, Some("owner.control"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "not the owner's own run");
        let (status, _) = post(finish, json!({})).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = post(uri, report(&[message()])).await;
        assert_eq!(status, StatusCode::GONE);
    }

    /// A sender repeats what it could not deliver.  What only came late must
    /// not stop it, and what can never be applied must be told apart from a
    /// run that has ended.
    #[tokio::test]
    async fn a_late_report_is_taken_and_an_impossible_one_is_a_conflict() {
        let (app, _service) = app().await;
        let id = Uuid::new_v4();
        let uri = format!("/api/v1/agent-runs/{id}/events");
        let post = |uri: &str, body: Value| {
            let (app, uri) = (app.clone(), uri.to_string());
            async move {
                send(&app, "POST", &uri, Some("worker.use"), Some(body))
                    .await
                    .0
            }
        };
        post("/api/v1/agent-runs", new_run(id, true)).await;
        let start = now_utc();
        let task = |agent: &str, second: i64, state: TaskState| AgentEvent {
            at: start + chrono::Duration::seconds(second),
            ..task(agent, 0, "t1", state)
        };
        for (event, status) in [
            (task("boss", 2, TaskState::Completed), StatusCode::OK),
            (task("boss", 0, TaskState::Submitted), StatusCode::OK),
            (task("boss", 3, TaskState::Working), StatusCode::CONFLICT),
        ] {
            assert_eq!(post(&uri, report(&[event])).await, status);
        }
        let check = AgentEvent {
            at: start,
            ..check("helper", 0, "t1", Verdict::Upheld)
        };
        assert_eq!(
            post(&uri, report(&[check.clone()])).await,
            StatusCode::CONFLICT,
            "nobody is known to have worked on it"
        );
        let late = task("helper", 1, TaskState::Working);
        assert_eq!(post(&uri, report(&[late])).await, StatusCode::OK);
        assert_eq!(
            post(&uri, report(&[check])).await,
            StatusCode::CONFLICT,
            "the helper worked on it"
        );
    }

    #[tokio::test]
    async fn an_observed_run_cannot_be_stopped() {
        let (app, _service) = app().await;
        let id = Uuid::new_v4();
        let (status, _) = send(
            &app,
            "POST",
            "/api/v1/agent-runs",
            Some("worker.use"),
            Some(new_run(id, false)),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let stop = format!("/api/v1/agent-runs/{id}/stop");
        let (status, _) = send(&app, "POST", &stop, Some("admin-token"), None).await;
        assert_eq!(status, StatusCode::CONFLICT);
    }

    /// Reads server-sent events from a response body.
    struct Frames {
        body: axum::body::BodyDataStream,
        text: String,
    }

    impl Frames {
        async fn open(app: &Router) -> Self {
            let request = Request::builder()
                .uri("/api/v1/agents/stream")
                .header("authorization", "Bearer viewer.observe")
                .body(Body::empty())
                .expect("request");
            let response = app.clone().oneshot(request).await.expect("response");
            assert_eq!(response.status(), StatusCode::OK);
            Self {
                body: response.into_body().into_data_stream(),
                text: String::new(),
            }
        }

        async fn next(&mut self) -> Option<(String, Value)> {
            loop {
                if let Some(end) = self.text.find("\n\n") {
                    let frame: String = self.text.drain(..end + 2).collect();
                    let field = |name: &str| {
                        frame
                            .lines()
                            .find_map(|line| line.strip_prefix(name))
                            .map(|value| value.trim().to_string())
                    };
                    if let (Some(event), Some(data)) = (field("event:"), field("data:")) {
                        return Some((event, serde_json::from_str(&data).expect("json")));
                    }
                    continue;
                }
                let chunk = tokio::time::timeout(Duration::from_secs(10), self.body.next())
                    .await
                    .expect("a frame within ten seconds")?
                    .expect("chunk");
                self.text
                    .push_str(std::str::from_utf8(&chunk).expect("utf-8"));
            }
        }
    }

    /// Who may read keeps the stream, whose right is withdrawn loses it.
    #[tokio::test]
    async fn a_withdrawn_right_ends_an_open_stream() {
        let gone = Gone::default();
        let (app, _service) = app_with(gone.clone(), 1).await;
        let id = Uuid::new_v4();
        send(
            &app,
            "POST",
            "/api/v1/agent-runs",
            Some("worker.use"),
            Some(new_run(id, true)),
        )
        .await;
        let mut frames = Frames::open(&app).await;
        assert_eq!(frames.next().await.expect("frame").0, "snapshot");
        let reader = tokio::spawn(async move {
            let first = frames.next().await;
            (first, frames)
        });
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        store(&app, id, &[message()]).await;
        let (update, mut frames) = reader.await.expect("reader");
        assert_eq!(update.expect("still open after two checks").0, "update");

        gone.lock().expect("lock").push("viewer".to_string());
        assert!(frames.next().await.is_none(), "the stream ends");
    }

    async fn store(app: &Router, id: Uuid, events: &[AgentEvent]) {
        let (status, answer) = send(
            app,
            "POST",
            &format!("/api/v1/agent-runs/{id}/events"),
            Some("worker.use"),
            Some(report(events)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }

    #[tokio::test]
    async fn a_reader_chooses_the_time_that_the_snapshot_covers() {
        let (app, _service) = app().await;
        for (uri, status, window, seconds) in [
            ("/api/v1/agents", 200, json!("15min"), json!(900)),
            ("/api/v1/agents?window=1h", 200, json!("1h"), json!(3600)),
            ("/api/v1/agents?window=run", 200, json!("run"), Value::Null),
            ("/api/v1/agents?window=ever", 400, Value::Null, Value::Null),
        ] {
            let (answered, body) = send(&app, "GET", uri, Some("viewer.observe"), None).await;
            assert_eq!(answered.as_u16(), status, "{uri}");
            assert_eq!(body["window"], window, "{uri}");
            assert_eq!(body["window_seconds"], seconds, "{uri}");
        }
    }

    #[tokio::test]
    async fn the_stream_starts_with_a_snapshot_and_misses_nothing() {
        let (app, service) = app().await;
        let id = Uuid::new_v4();
        send(
            &app,
            "POST",
            "/api/v1/agent-runs",
            Some("worker.use"),
            Some(new_run(id, true)),
        )
        .await;
        store(&app, id, &[message()]).await;

        let mut frames = Frames::open(&app).await;
        let (kind, snapshot) = frames.next().await.expect("frame");
        assert_eq!(kind, "snapshot");
        assert_eq!(snapshot["schema"], SNAPSHOT_SCHEMA);
        assert_eq!(snapshot["runs"][0]["run"]["revision"], 2);
        assert_eq!(
            snapshot["runs"][0]["events"].as_array().map(Vec::len),
            Some(1)
        );

        // A change stored after the connection, one while the reader is
        // busy, and a stop: each arrives once, in order, without a gap.
        for _ in 0..3 {
            store(&app, id, &[message()]).await;
        }
        send(
            &app,
            "POST",
            "/api/v1/agent-runs/stop-all",
            Some("owner.control"),
            None,
        )
        .await;
        for revision in 3..=6 {
            let (kind, update) = frames.next().await.expect("frame");
            assert_eq!(kind, "update");
            assert_eq!(update["run"]["revision"], revision);
        }

        // A reader that falls far behind gets the whole picture again.
        let mut last = 0;
        for _ in 0..300 {
            store(&app, id, &[message()]).await;
        }
        let mut snapshots = 0;
        while last < 306 {
            let (kind, value) = frames.next().await.expect("frame");
            let revision = if kind == "snapshot" {
                snapshots += 1;
                &value["runs"][0]["run"]["revision"]
            } else {
                &value["run"]["revision"]
            }
            .as_i64()
            .expect("revision");
            assert!(
                kind == "snapshot" || revision == last + 1 || last == 0,
                "gap from {last} to {revision} without a snapshot"
            );
            last = revision;
        }
        assert!(snapshots > 0, "300 changes do not fit the channel");

        service.begin_shutdown();
        assert!(
            frames.next().await.is_none(),
            "the stream ends with the server"
        );
    }
}
