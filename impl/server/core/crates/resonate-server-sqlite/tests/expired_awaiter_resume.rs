//! Regression test: settling an awaited promise must not resume an awaiter
//! whose own deadline has already passed (`now >= awaiter.timeout_at`),
//! matching the formal specification (`settlePromise` / `expirePromise`) and
//! the reference oracle.

use resonate_core::types::{RequestEnvelope, RequestHead, SUPPORTED_VERSIONS};
use resonate_server_sqlite::SqliteEngine;
use resonate_sql::engine::{Engine, Input, Outgoing, Timeout};
use serde_json::{json, Value};

const T0: i64 = 1_700_000_000_000;
const W: &str = "poll://any@w";

fn req(kind: &str, data: Value) -> RequestEnvelope {
    RequestEnvelope {
        kind: kind.to_string(),
        head: RequestHead {
            corr_id: "t".to_string(),
            version: SUPPORTED_VERSIONS[0].to_string(),
            auth: None,
            debug_time: None,
        },
        data,
    }
}

fn executes(messages: &[Outgoing]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|m| match m {
            Outgoing::Execute { task_id, .. } => Some(task_id.clone()),
            Outgoing::Unblock { .. } => None,
        })
        .collect()
}

async fn setup_suspended_awaiter(sqlite: &SqliteEngine) {
    for r in [
        req(
            "promise.create",
            json!({
                "id": "o:a",
                "timeoutAt": T0 + 1_000,
                "param": {},
                "tags": { "resonate:target": W }
            }),
        ),
        req(
            "promise.create",
            json!({
                "id": "o:b",
                "timeoutAt": T0 + 2_000,
                "param": {},
                "tags": { "resonate:target": W }
            }),
        ),
        req(
            "task.acquire",
            json!({ "id": "o:a", "version": 0, "pid": "p1", "ttl": 60_000 }),
        ),
        req(
            "task.suspend",
            json!({
                "id": "o:a",
                "version": 1,
                "actions": [{
                    "kind": "promise.register_callback",
                    "head": {},
                    "data": { "awaited": "o:b", "awaiter": "o:a" }
                }]
            }),
        ),
    ] {
        let out = sqlite.process(Input::External(&r), T0).await;
        assert_eq!(out.response.unwrap().head.status, 200);
    }
}

async fn assert_awaiter_not_resumed(sqlite: &SqliteEngine, now: i64, messages: &[Outgoing]) {
    assert!(
        executes(messages).is_empty(),
        "expired awaiter must not be emitted for execution, got {messages:?}"
    );
    let snap = sqlite
        .process(Input::External(&req("debug.snap", json!({}))), now)
        .await
        .response
        .unwrap()
        .data;
    let task = snap["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == "o:a")
        .expect("task o:a present in snapshot");
    assert_eq!(
        task["state"], "suspended",
        "expired awaiter must stay suspended until its own deadline settles it, got {task:?}"
    );
    assert_eq!(
        task["resumes"], 0,
        "expired awaiter must not accrue resumes, got {task:?}"
    );
    assert!(
        snap["taskTimeouts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["id"] != "o:a"),
        "expired awaiter must not arm a retry timeout, got {:?}",
        snap["taskTimeouts"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn settle_awaited_does_not_resume_expired_awaiter() {
    let sqlite = SqliteEngine::open(":memory:", 30_000, 10, true, true).unwrap();
    setup_suspended_awaiter(&sqlite).await;

    // Advance past awaiter `o:a` deadline (T0 + 1_000), settle `o:b` directly.
    let now = T0 + 1_500;
    let settle = req(
        "promise.settle",
        json!({ "id": "o:b", "state": "resolved", "value": {} }),
    );
    let out = sqlite.process(Input::External(&settle), now).await;
    assert_eq!(out.response.unwrap().head.status, 200);
    assert_awaiter_not_resumed(&sqlite, now, &out.messages).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn narrow_timeout_of_awaited_does_not_resume_expired_awaiter() {
    let sqlite = SqliteEngine::open(":memory:", 30_000, 10, true, true).unwrap();
    setup_suspended_awaiter(&sqlite).await;

    // Advance past BOTH deadlines; fire narrow PromiseTimeout for `o:b` only.
    let now = T0 + 2_500;
    let out = sqlite
        .process(
            Input::Internal(Timeout::PromiseTimeout {
                promise_id: "o:b".to_string(),
            }),
            now,
        )
        .await;
    assert_awaiter_not_resumed(&sqlite, now, &out.messages).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_get_expiry_of_awaited_does_not_resume_expired_awaiter() {
    let sqlite = SqliteEngine::open(":memory:", 30_000, 10, true, true).unwrap();
    setup_suspended_awaiter(&sqlite).await;

    // Advance past BOTH deadlines; lazy `promise.get` expires `o:b` only.
    let now = T0 + 2_500;
    let get_b = req("promise.get", json!({ "id": "o:b" }));
    let out = sqlite.process(Input::External(&get_b), now).await;
    assert_eq!(out.response.unwrap().head.status, 200);
    assert_awaiter_not_resumed(&sqlite, now, &out.messages).await;
}
