//! Concurrent expiry on MySQL 8. Needs TEST_MYSQL_URL, including SELECT on
//! performance_schema and PROCESS to observe lock waits. Empties that database.

use resonate_core::types::{RequestEnvelope, RequestHead, SUPPORTED_VERSIONS};
use resonate_server_mysql::MysqlEngine;
use resonate_sql::engine::{Engine, Input, Output, Timeout};
use serde_json::{json, Value};
use sqlx::{Connection, MySqlConnection, Row};
use std::sync::Arc;
use std::time::{Duration, Instant};

const T0: i64 = 1_700_000_000_000;
const DUE: i64 = T0 + 1_000;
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

async fn send(e: &MysqlEngine, kind: &str, data: Value, now: i64) -> Output {
    let out = e.process(Input::External(&req(kind, data)), now).await;
    let response = out.response.as_ref().expect("a response");
    assert_eq!(response.head.status, 200, "{kind}: {:?}", response.data);
    out
}

// Wait for a real InnoDB row-lock wait, not an assumed sleep long enough for
// the other operation to reach its SELECT/UPDATE. Return the waiting session
// so the next step can wait for a third operation blocked on this one.
async fn blocked_on(c: &mut MySqlConnection, holder: u64, table: &str) -> u64 {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let row = sqlx::query(
            "SELECT t.PROCESSLIST_ID AS id
             FROM performance_schema.data_lock_waits w
             JOIN performance_schema.data_locks l
               ON l.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
             JOIN performance_schema.threads t ON t.THREAD_ID = w.REQUESTING_THREAD_ID
             JOIN information_schema.innodb_trx b
               ON b.trx_id = w.BLOCKING_ENGINE_TRANSACTION_ID
             WHERE b.trx_mysql_thread_id = ? AND l.OBJECT_SCHEMA = DATABASE()
               AND l.OBJECT_NAME = ?",
        )
        .bind(holder)
        .bind(table)
        .fetch_optional(&mut *c)
        .await
        .expect("observe row-lock waits");
        if let Some(row) = row {
            return row.get("id");
        }
        assert!(
            Instant::now() < until,
            "no waiter on {table} held by {holder}"
        );
        // InnoDB refreshes innodb_trx only after 100 ms without a read.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn timeout_decisions_serialize_with_settlement() {
    let Ok(url) = std::env::var("TEST_MYSQL_URL") else {
        eprintln!("TEST_MYSQL_URL not set: skipped");
        return;
    };
    let e = Arc::new(
        MysqlEngine::connect(&url, 2, 1_000, 10, true)
            .await
            .expect("connect"),
    );
    let mut observer = MySqlConnection::connect(&url).await.expect("observer");
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut observer)
        .await
        .expect("server version");
    if version.contains("TiDB") {
        eprintln!("MySQL 8 lock-wait inspection is unavailable on TiDB: skipped");
        return;
    }
    e.init(true).await.expect("schema");
    send(&e, "debug.reset", json!({}), T0).await;
    let mut gate = MySqlConnection::connect(&url).await.expect("gate");
    let gate_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut gate)
        .await
        .expect("session id");

    // Even a no-op UPDATE fires the trigger. Count the writes so a second
    // cascade cannot hide behind already-deleted listeners or ready callbacks.
    sqlx::raw_sql(
        "DROP TRIGGER IF EXISTS timeout_updates;
        DROP TABLE IF EXISTS timeout_updates;
        CREATE TABLE timeout_updates (id VARCHAR(255) PRIMARY KEY, writes BIGINT NOT NULL);
        CREATE TRIGGER timeout_updates AFTER UPDATE ON promises FOR EACH ROW
            UPDATE timeout_updates SET writes = writes + 1 WHERE id = NEW.id",
    )
    .execute(&mut observer)
    .await
    .expect("install update observer");

    let mut failures = Vec::new();
    for (kind, precise, action) in [
        ("promise", false, "settle"),
        ("promise", true, "settle"),
        ("lazy", false, "settle"),
        ("lazy", false, "get"),
        ("retry", false, "settle"),
        ("retry", true, "settle"),
        ("lease", false, "settle"),
        ("lease", true, "settle"),
        ("retry", false, "acquire"),
        ("retry", true, "acquire"),
        ("lease", false, "heartbeat"),
        ("lease", true, "heartbeat"),
    ] {
        for attempt in 0..8 {
            let id = format!("race:{kind}-{precise}-{action}-{attempt}");
            let has_task = kind == "retry" || kind == "lease";
            let tags = if has_task {
                json!({"resonate:target": W})
            } else {
                json!({"resonate:scope": "global"})
            };
            let promise_due = if has_task { DUE + 60_000 } else { DUE };
            send(
                &e,
                "promise.create",
                json!({"id": id, "timeoutAt": promise_due,
                "tags": tags}),
                T0,
            )
            .await;
            if kind == "lease" {
                send(
                    &e,
                    "task.acquire",
                    json!({"id": id, "version": 0, "pid": "worker", "ttl": DUE - T0}),
                    T0,
                )
                .await;
            }
            send(
                &e,
                "promise.register_listener",
                json!({"awaited": id, "address": W}),
                T0,
            )
            .await;

            sqlx::query("INSERT INTO timeout_updates VALUES (?, 0)")
                .bind(&id)
                .execute(&mut observer)
                .await
                .expect("observe this promise");

            // A holds the promise lock after its first UPDATE, but cannot
            // finish the trigger (or commit) until this row is released.
            let mut held = gate.begin().await.expect("begin gate");
            sqlx::query("SELECT id FROM timeout_updates WHERE id = ? FOR UPDATE")
                .bind(&id)
                .fetch_one(&mut *held)
                .await
                .expect("hold update observer");
            let a = Arc::clone(&e);
            let a_id = id.clone();
            let winner = tokio::spawn(async move {
                match action {
                    "get" => send(&a, "promise.get", json!({"id": a_id}), DUE).await,
                    "acquire" => {
                        send(
                            &a,
                            "task.acquire",
                            json!({"id": a_id, "version": 0,
                        "pid": "worker", "ttl": 1_000}),
                            DUE - 1,
                        )
                        .await
                    }
                    "heartbeat" => {
                        send(
                            &a,
                            "task.heartbeat",
                            json!({"pid": "worker",
                        "tasks": [{"id": a_id, "version": 1}]}),
                            DUE - 1,
                        )
                        .await
                    }
                    _ => {
                        send(
                            &a,
                            "promise.settle",
                            json!({"id": a_id, "state": "resolved",
                        "value": {"data": "aGVsbG8="}}),
                            DUE - 1,
                        )
                        .await
                    }
                }
            });
            let winning_session = blocked_on(&mut observer, gate_id, "timeout_updates").await;

            // B starts after A has updated the promise, before A commits.
            // An unlocked read collects the old pending row, then blocks in
            // UPDATE. A locking read waits and rechecks the committed state.
            let b = Arc::clone(&e);
            let b_id = id.clone();
            let loser = tokio::spawn(async move {
                if kind == "lazy" {
                    send(&b, "promise.get", json!({"id": b_id}), DUE).await
                } else if precise {
                    let timeout = match kind {
                        "retry" => Timeout::TaskRetryTimeout { task_id: b_id },
                        "lease" => Timeout::TaskLeaseTimeout {
                            task_id: b_id,
                            pid: "worker".into(),
                        },
                        _ => Timeout::PromiseTimeout { promise_id: b_id },
                    };
                    b.process(Input::Internal(timeout), DUE).await
                } else {
                    let (_, messages, timeouts) = b.tick(DUE).await.expect("sweep");
                    Output {
                        response: None,
                        messages,
                        timeouts,
                    }
                }
            });
            blocked_on(&mut observer, winning_session, "promises").await;
            held.rollback().await.expect("release update observer");
            let won = winner.await.expect("winning task");
            let lost = loser.await.expect("losing task");
            let read = send(&e, "promise.get", json!({"id": id}), DUE + 1).await;
            let stored = &read.response.as_ref().unwrap().data["promise"];
            let settles = action == "settle" || action == "get";
            let promise_ok = if settles {
                let acknowledged = &won.response.as_ref().unwrap().data["promise"];
                let expected = if action == "get" {
                    "rejected_timedout"
                } else {
                    "resolved"
                };
                assert_eq!(acknowledged["state"], expected);
                stored == acknowledged
            } else {
                stored["state"] == "pending"
            };
            let updates: i64 =
                sqlx::query_scalar("SELECT writes FROM timeout_updates WHERE id = ?")
                    .bind(&id)
                    .fetch_one(&mut observer)
                    .await
                    .expect("count writes");
            // Settlement writes the promise, then fulfils its task. Acquire
            // and heartbeat each update only once. B must add no cascade work.
            let expected_updates = if settles { 2 } else { 1 };
            let task_ok = if has_task {
                let task = send(&e, "task.get", json!({"id": id}), DUE + 1).await;
                let expected = if settles { "fulfilled" } else { "acquired" };
                task.response.as_ref().unwrap().data["task"]["state"] == expected
            } else {
                true
            };
            if !promise_ok
                || !task_ok
                || updates != expected_updates
                || won.messages.len() != usize::from(settles)
                || !lost.messages.is_empty()
                || !lost.timeouts.is_empty()
            {
                failures.push(format!("{id}: promise preserved={promise_ok}, task preserved={task_ok}, \
                    writes={updates} (expected {expected_updates}), winner messages={}, losing messages={}, losing deadlines={}",
                    won.messages.len(), lost.messages.len(), lost.timeouts.len()));
            }
        }
    }
    sqlx::raw_sql("DROP TRIGGER timeout_updates; DROP TABLE timeout_updates")
        .execute(&mut observer)
        .await
        .expect("remove update observer");
    assert!(
        failures.is_empty(),
        "timeout decisions did not serialize:\n{}",
        failures.join("\n")
    );
}
