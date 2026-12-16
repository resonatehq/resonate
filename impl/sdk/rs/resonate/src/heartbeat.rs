use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::send::{Sender, TaskRef};

/// Heartbeat trait for keeping task leases alive.
///
/// Implementations track a set of active tasks and periodically
/// send heartbeat requests to the server for all of them.
pub trait Heartbeat: Send + Sync {
    /// Add a task to the heartbeat set. Starts the heartbeat loop
    /// if this is the first tracked task.
    fn start(&self, task_id: &str, task_version: i64);

    /// Remove a task from the heartbeat set. Stops the heartbeat loop
    /// if no tasks remain.
    fn stop(&self, task_id: &str);

    /// Shut down the heartbeat entirely, clearing all tracked tasks
    /// and aborting the loop. Called on graceful shutdown.
    fn shutdown(&self);
}

/// No-op heartbeat for local mode.
pub struct NoopHeartbeat;

impl Heartbeat for NoopHeartbeat {
    fn start(&self, _task_id: &str, _task_version: i64) {}
    fn stop(&self, _task_id: &str) {}
    fn shutdown(&self) {}
}

/// Async heartbeat that sends task.heartbeat requests at regular intervals
/// for all currently tracked tasks.
///
/// Uses `Sender` (not raw `Transport`) so the request goes through the
/// standard protocol envelope with corrId, version header, etc.
pub struct AsyncHeartbeat {
    pid: String,
    interval_ms: u64,
    sender: Sender,
    active_tasks: Arc<Mutex<HashMap<String, i64>>>,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl AsyncHeartbeat {
    pub fn new(pid: String, interval_ms: u64, sender: Sender) -> Self {
        Self {
            pid,
            interval_ms,
            sender,
            active_tasks: Arc::new(Mutex::new(HashMap::new())),
            handle: Mutex::new(None),
        }
    }

    /// Returns the number of currently tracked tasks.
    pub fn task_count(&self) -> usize {
        self.active_tasks.lock().len()
    }

    /// Returns whether the heartbeat loop is currently running.
    pub fn is_running(&self) -> bool {
        self.handle.lock().is_some()
    }

    /// Returns a snapshot of the currently tracked tasks (id → version).
    pub fn tracked_tasks(&self) -> HashMap<String, i64> {
        self.active_tasks.lock().clone()
    }

    /// Spawn the heartbeat loop if not already running.
    ///
    /// Callers must hold `self.active_tasks` while invoking this so `start`,
    /// `stop`, and `shutdown` follow a single lock order (`active_tasks` ->
    /// `handle`) and cannot race to abort a loop while a task is active.
    fn ensure_loop_running_locked(&self) {
        let mut handle = self.handle.lock();
        if handle.is_some() {
            return;
        }

        let pid = self.pid.clone();
        let interval = std::time::Duration::from_millis(self.interval_ms);
        let sender = self.sender.clone();
        let active_tasks = self.active_tasks.clone();

        *handle = Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;

                // Snapshot active tasks and group by origin: the server
                // enforces that every task in a single `task.heartbeat`
                // request belongs to the same origin (prefix before ':').
                let batches: Vec<Vec<TaskRef>> = {
                    let map = active_tasks.lock();
                    let mut by_origin: BTreeMap<String, Vec<TaskRef>> = BTreeMap::new();
                    for (id, version) in map.iter() {
                        let origin = id.split_once(':').map(|(o, _)| o).unwrap_or(id);
                        by_origin
                            .entry(origin.to_string())
                            .or_default()
                            .push(TaskRef {
                                id: id.clone(),
                                version: *version,
                            });
                    }
                    by_origin.into_values().collect()
                };

                for tasks in batches {
                    if let Err(e) = sender.task_heartbeat(&pid, tasks).await {
                        tracing::warn!(error = %e, "heartbeat failed");
                    }
                }
            }
        }));
    }
}

impl Heartbeat for AsyncHeartbeat {
    fn start(&self, task_id: &str, task_version: i64) {
        let mut map = self.active_tasks.lock();
        map.insert(task_id.to_string(), task_version);
        self.ensure_loop_running_locked();
    }

    fn stop(&self, task_id: &str) {
        let mut map = self.active_tasks.lock();
        map.remove(task_id);
        if map.is_empty() {
            let mut handle = self.handle.lock();
            if let Some(h) = handle.take() {
                h.abort();
            }
        }
    }

    fn shutdown(&self) {
        let mut map = self.active_tasks.lock();
        map.clear();
        let mut handle = self.handle.lock();
        if let Some(h) = handle.take() {
            h.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestHarness;

    fn test_heartbeat(sender: Sender) -> AsyncHeartbeat {
        AsyncHeartbeat::new("test-pid".to_string(), 50, sender)
    }

    // ── Task tracking ──────────────────────────────────────────────

    #[tokio::test]
    async fn start_adds_task_to_tracked_set() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        assert_eq!(hb.task_count(), 1);

        let tasks = hb.tracked_tasks();
        assert_eq!(tasks.get("task-1"), Some(&1));

        hb.shutdown();
    }

    #[tokio::test]
    async fn start_multiple_tasks_all_tracked() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 5);
        hb.start("task-3", 10);
        assert_eq!(hb.task_count(), 3);

        let tasks = hb.tracked_tasks();
        assert_eq!(tasks.get("task-1"), Some(&1));
        assert_eq!(tasks.get("task-2"), Some(&5));
        assert_eq!(tasks.get("task-3"), Some(&10));

        hb.shutdown();
    }

    #[tokio::test]
    async fn stop_removes_task_from_tracked_set() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 2);
        assert_eq!(hb.task_count(), 2);

        hb.stop("task-1");
        assert_eq!(hb.task_count(), 1);
        assert!(!hb.tracked_tasks().contains_key("task-1"));
        assert_eq!(hb.tracked_tasks().get("task-2"), Some(&2));

        hb.shutdown();
    }

    #[tokio::test]
    async fn stop_nonexistent_task_is_harmless() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.stop("nonexistent");
        assert_eq!(hb.task_count(), 1);

        hb.shutdown();
    }

    #[tokio::test]
    async fn start_same_task_twice_updates_version() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-1", 5);
        assert_eq!(hb.task_count(), 1);
        assert_eq!(hb.tracked_tasks().get("task-1"), Some(&5));

        hb.shutdown();
    }

    // ── Loop lifecycle ─────────────────────────────────────────────

    #[tokio::test]
    async fn loop_not_running_initially() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        assert!(!hb.is_running());
    }

    #[tokio::test]
    async fn loop_starts_on_first_task() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        assert!(hb.is_running());

        hb.shutdown();
    }

    #[tokio::test]
    async fn loop_stays_running_while_tasks_remain() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 2);
        assert!(hb.is_running());

        hb.stop("task-1");
        assert!(
            hb.is_running(),
            "loop should stay running with task-2 still active"
        );

        hb.shutdown();
    }

    #[tokio::test]
    async fn loop_stops_when_last_task_removed() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        assert!(hb.is_running());

        hb.stop("task-1");
        assert!(!hb.is_running());
    }

    #[tokio::test]
    async fn loop_stops_when_last_of_multiple_tasks_removed() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 2);
        hb.stop("task-1");
        assert!(hb.is_running());

        hb.stop("task-2");
        assert!(!hb.is_running());
    }

    #[tokio::test]
    async fn loop_restarts_after_stop_and_new_start() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        assert!(hb.is_running());

        hb.stop("task-1");
        assert!(!hb.is_running());

        hb.start("task-2", 2);
        assert!(hb.is_running());

        hb.shutdown();
    }

    // ── Shutdown ───────────────────────────────────────────────────

    #[tokio::test]
    async fn shutdown_clears_all_tasks_and_stops_loop() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 2);
        hb.start("task-3", 3);
        assert_eq!(hb.task_count(), 3);
        assert!(hb.is_running());

        hb.shutdown();
        assert_eq!(hb.task_count(), 0);
        assert!(!hb.is_running());
    }

    #[tokio::test]
    async fn shutdown_when_already_idle_is_harmless() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.shutdown();
        assert_eq!(hb.task_count(), 0);
        assert!(!hb.is_running());
    }

    // ── Heartbeat sends ────────────────────────────────────────────

    #[tokio::test]
    async fn heartbeat_sends_request_with_tracked_tasks() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 5);

        // Wait for at least one heartbeat tick
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;

        hb.shutdown();

        let requests = harness.sent_requests_json().await;
        let heartbeats: Vec<_> = requests
            .iter()
            .filter(|r| r["kind"] == "task.heartbeat")
            .collect();

        assert!(
            !heartbeats.is_empty(),
            "should have sent at least one heartbeat"
        );

        // Check every heartbeat carries the worker pid and both tracked tasks
        // are heartbeated (grouped by origin).
        let mut seen_ids = std::collections::HashSet::new();
        for hb_req in &heartbeats {
            assert_eq!(hb_req["pid"], "test-pid");
            for task in hb_req["tasks"].as_array().unwrap() {
                seen_ids.insert(task["id"].as_str().unwrap());
            }
        }
        assert!(seen_ids.contains("task-1"));
        assert!(seen_ids.contains("task-2"));
    }

    #[tokio::test]
    async fn heartbeat_reflects_task_removal() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("task-1", 1);
        hb.start("task-2", 2);

        // Wait for a heartbeat with both tasks
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        // Remove task-1
        hb.stop("task-1");

        // Wait for another heartbeat with only task-2
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        hb.shutdown();

        let requests = harness.sent_requests_json().await;
        let heartbeats: Vec<_> = requests
            .iter()
            .filter(|r| r["kind"] == "task.heartbeat")
            .collect();

        // The last heartbeat should only contain task-2
        let last_hb = heartbeats.last().unwrap();
        let tasks = last_hb["tasks"].as_array().unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0]["id"], "task-2");
    }

    #[tokio::test]
    async fn heartbeat_groups_tasks_by_origin() {
        let harness = TestHarness::new();
        let hb = test_heartbeat(harness.build_sender());

        hb.start("order-1", 1);
        hb.start("order-1:0", 2);
        hb.start("order-2", 3);

        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
        hb.shutdown();

        let requests = harness.sent_requests_json().await;
        let heartbeats: Vec<_> = requests
            .iter()
            .filter(|r| r["kind"] == "task.heartbeat")
            .collect();
        assert!(!heartbeats.is_empty(), "expected heartbeat requests");

        let mut saw_order_1_batch = false;
        let mut saw_order_2_batch = false;
        for hb_req in &heartbeats {
            let tasks = hb_req["tasks"].as_array().unwrap();
            assert!(!tasks.is_empty());
            let origins: std::collections::HashSet<&str> = tasks
                .iter()
                .map(|t| {
                    let id = t["id"].as_str().unwrap();
                    id.split_once(':').map(|(o, _)| o).unwrap_or(id)
                })
                .collect();
            assert_eq!(
                origins.len(),
                1,
                "heartbeat request mixed tasks from multiple origins: {tasks:?}"
            );
            let ids: Vec<&str> = tasks.iter().map(|t| t["id"].as_str().unwrap()).collect();
            if ids.contains(&"order-1") && ids.contains(&"order-1:0") {
                saw_order_1_batch = true;
            }
            if ids == vec!["order-2"] {
                saw_order_2_batch = true;
            }
        }
        assert!(
            saw_order_1_batch,
            "same-origin tasks order-1 and order-1:0 should be batched together"
        );
        assert!(
            saw_order_2_batch,
            "order-2 should be heartbeated separately"
        );
    }

    // ── NoopHeartbeat ──────────────────────────────────────────────

    #[test]
    fn noop_heartbeat_start_stop_shutdown_are_harmless() {
        let hb = NoopHeartbeat;
        hb.start("task-1", 1);
        hb.start("task-2", 2);
        hb.stop("task-1");
        hb.stop("nonexistent");
        hb.shutdown();
    }
}
