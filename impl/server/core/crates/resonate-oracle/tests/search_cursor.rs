//! Regression test: `promise.search`, `task.search`, and `schedule.search`
//! with a cursor at or past the last matching ID must return an empty page
//! rather than wrapping around to index 0, matching SQLite/Postgres/MySQL,
//! ScyllaDB, and BlobServer.

use resonate_core::types::{RequestEnvelope, RequestHead, SUPPORTED_VERSIONS};
use resonate_oracle::Oracle;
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
            debug_time: Some(T0),
        },
        data,
    }
}

#[test]
fn promise_search_cursor_past_end_returns_empty() {
    let mut oracle = Oracle::new();
    let r = req(
        "promise.create",
        json!({
            "id": "p1",
            "timeoutAt": T0 + 10_000,
            "param": {},
            "tags": { "resonate:target": W }
        }),
    );
    assert_eq!(oracle.apply(&r).head.status, 200);

    for cursor in ["p1", "z9"] {
        let resp = oracle.apply(&req(
            "promise.search",
            json!({ "cursor": cursor, "limit": 10 }),
        ));
        assert_eq!(resp.head.status, 200);
        let promises = resp.data["promises"].as_array().unwrap();
        assert!(
            promises.is_empty(),
            "cursor={cursor} should return empty page, got {promises:?}"
        );
        assert!(resp.data.get("cursor").is_none_or(Value::is_null));
    }
}

#[test]
fn task_search_cursor_past_end_returns_empty() {
    let mut oracle = Oracle::new();
    let r = req(
        "promise.create",
        json!({
            "id": "p1",
            "timeoutAt": T0 + 10_000,
            "param": {},
            "tags": { "resonate:target": W }
        }),
    );
    assert_eq!(oracle.apply(&r).head.status, 200);

    for cursor in ["p1", "z9"] {
        let resp = oracle.apply(&req(
            "task.search",
            json!({ "cursor": cursor, "limit": 10 }),
        ));
        assert_eq!(resp.head.status, 200);
        let tasks = resp.data["tasks"].as_array().unwrap();
        assert!(
            tasks.is_empty(),
            "cursor={cursor} should return empty page, got {tasks:?}"
        );
        assert!(resp.data.get("cursor").is_none_or(Value::is_null));
    }
}

#[test]
fn schedule_search_cursor_past_end_returns_empty() {
    let mut oracle = Oracle::new();
    let r = req(
        "schedule.create",
        json!({
            "id": "s1",
            "cron": "* * * * *",
            "promiseId": "s1-{{.timestamp}}",
            "promiseTimeout": 10_000,
            "promiseParam": {},
            "promiseTags": { "resonate:target": W }
        }),
    );
    assert_eq!(oracle.apply(&r).head.status, 200);

    for cursor in ["s1", "z9"] {
        let resp = oracle.apply(&req(
            "schedule.search",
            json!({ "cursor": cursor, "limit": 10 }),
        ));
        assert_eq!(resp.head.status, 200);
        let schedules = resp.data["schedules"].as_array().unwrap();
        assert!(
            schedules.is_empty(),
            "cursor={cursor} should return empty page, got {schedules:?}"
        );
        assert!(resp.data.get("cursor").is_none_or(Value::is_null));
    }
}
