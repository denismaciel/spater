use std::collections::HashSet;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use prost::Message;

use super::{advance, reset, MemoryRdb};
use crate::base::{pb, TaskMessage, TaskState};
use crate::rdb::{Error, ARCHIVED_EXPIRATION, MAX_ARCHIVE_SIZE, MAX_EVENTS};

fn unique_url(name: &str) -> String {
    let url = format!("memory://unit_test_{name}");
    reset(Some(&url));
    url
}

fn msg(queue: &str, id: &str) -> TaskMessage {
    TaskMessage {
        r#type: "job".into(),
        payload: b"hello".to_vec(),
        id: id.into(),
        queue: queue.into(),
        retry: 3,
        ..Default::default()
    }
}

fn assert_queue_invariants(rdb: &MemoryRdb, qname: &str) {
    let d = rdb.data();
    let Some(q) = d.queues.get(qname) else {
        return;
    };

    // 1. Cached memory_usage must match recomputed encoded sizes.
    let expected_mem: i64 = q
        .tasks
        .values()
        .map(|t| (t.msg.encoded_len() + t.result.as_ref().map_or(0, Vec::len)) as i64)
        .sum();
    assert_eq!(q.memory_usage, expected_mem, "memory_usage drift");

    // 2. Empty groups must never remain in q.groups.
    for (group, members) in &q.groups {
        assert!(!members.is_empty(), "empty group {group:?} leaked");
    }

    // 3. Every task appears in exactly one secondary index matching its state/key.
    let mut seen = HashSet::new();
    let mut check_set = |set: &std::collections::BTreeSet<(chrono::DateTime<Utc>, String)>,
                         expected_state: TaskState,
                         expected_group: Option<&str>,
                         expected_set: Option<&str>| {
        for (ts, id) in set {
            assert!(seen.insert(id.clone()), "task {id} indexed more than once");
            let t = q.tasks.get(id).expect("dangling index entry");
            assert_eq!(t.state, expected_state, "wrong state index for {id}");
            assert_eq!(
                t.group_key.as_deref(),
                expected_group.or(t.group_key.as_deref())
            );
            if expected_state == TaskState::Aggregating {
                assert_eq!(t.group_key.as_deref(), expected_group);
                assert_eq!(t.aggregation_set.as_deref(), expected_set);
            }
            let expected_ts = match expected_state {
                TaskState::Pending => t.pending_since.unwrap_or_default(),
                TaskState::Active => t.lease_expires_at.unwrap_or_default(),
                TaskState::Scheduled | TaskState::Retry => t.process_at.unwrap_or_default(),
                TaskState::Archived => t.archived_at.unwrap_or_default(),
                TaskState::Completed => t.expires_at.unwrap_or_default(),
                TaskState::Queued => t.queued_at.unwrap_or_default(),
                TaskState::Aggregating => t.grouped_at.unwrap_or_default(),
            };
            assert_eq!(*ts, expected_ts, "wrong timestamp key for {id}");
        }
    };

    check_set(&q.pending, TaskState::Pending, None, None);
    check_set(&q.active, TaskState::Active, None, None);
    check_set(&q.scheduled, TaskState::Scheduled, None, None);
    check_set(&q.retry, TaskState::Retry, None, None);
    check_set(&q.archived, TaskState::Archived, None, None);
    check_set(&q.completed, TaskState::Completed, None, None);
    check_set(&q.queued, TaskState::Queued, None, None);
    for (g, members) in &q.groups {
        check_set(members, TaskState::Aggregating, Some(g.as_str()), None);
    }
    for ((g, set_id), set) in &q.aggregation_sets {
        check_set(
            &set.members,
            TaskState::Aggregating,
            Some(g.as_str()),
            Some(set_id.as_str()),
        );
    }

    assert_eq!(
        seen.len(),
        q.tasks.len(),
        "index count ({}) != tasks.len() ({})",
        seen.len(),
        q.tasks.len()
    );
}

#[tokio::test]
async fn dequeue_order_and_requeue_priority() {
    let url = unique_url("dequeue_requeue");
    let rdb = MemoryRdb::connect(&url).await.unwrap();

    // Enqueue out of timestamp order, plus a timestamp tie.
    rdb.enqueue(&msg("q", "t3"), 3_000_000_000).await.unwrap();
    rdb.enqueue(&msg("q", "t1b"), 1_000_000_000).await.unwrap();
    rdb.enqueue(&msg("q", "t1a"), 1_000_000_000).await.unwrap();
    rdb.enqueue(&msg("q", "t2"), 2_000_000_000).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    let batch = rdb
        .dequeue_batch(&["q"], Duration::from_secs(30), 2)
        .await
        .unwrap();
    let ids: Vec<&str> = batch.iter().map(|(m, _)| m.id.as_str()).collect();
    assert_eq!(ids, vec!["t1a", "t1b"]);
    assert_queue_invariants(&rdb, "q");

    // Requeue t1b -> must jump ahead of t2 and t3.
    rdb.requeue(&batch[1].0).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    let next = rdb
        .dequeue_batch(&["q"], Duration::from_secs(30), 10)
        .await
        .unwrap();
    let next_ids: Vec<&str> = next.iter().map(|(m, _)| m.id.as_str()).collect();
    assert_eq!(next_ids, vec!["t1b", "t2", "t3"]);
    assert_queue_invariants(&rdb, "q");
}

#[tokio::test]
async fn forward_scheduled_retry_and_grouped_wakeup() {
    let url = unique_url("forward");
    let rdb = MemoryRdb::connect(&url).await.unwrap();
    let now = Utc::now().timestamp();

    let plain = msg("q", "plain");
    let mut grouped = msg("q", "grouped");
    grouped.group_key = "g1".into();
    let future = msg("q", "future");

    rdb.schedule(&plain, now - 10).await.unwrap();
    rdb.schedule(&grouped, now - 5).await.unwrap();
    rdb.schedule(&future, now + 3600).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    // Only grouped scheduled task due in q2 should not notify pending_notifier.
    let mut grouped_only = msg("q2", "g_only");
    grouped_only.group_key = "g2".into();
    rdb.schedule(&grouped_only, now - 1).await.unwrap();

    let notifier = rdb.pending_notifier();
    let notified = notifier.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let moved_q2 = rdb.forward_if_ready("q2").await.unwrap();
    assert_eq!(moved_q2, 1);
    assert_eq!(rdb.list_groups("q2").await.unwrap(), vec!["g2"]);
    assert_queue_invariants(&rdb, "q2");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut notified)
            .await
            .is_err(),
        "forwarding a grouped task must not wake pending_notifier"
    );

    // Forwarding q moves plain -> Pending (wakes) and grouped -> Aggregating.
    let moved_q = rdb.forward_if_ready("q").await.unwrap();
    assert_eq!(moved_q, 2);
    assert_queue_invariants(&rdb, "q");
    tokio::time::timeout(Duration::from_millis(100), notified)
        .await
        .expect("forwarding a plain task must wake pending_notifier");

    let stats = rdb.current_stats("q").await.unwrap();
    assert_eq!(stats.pending, 1);
    assert_eq!(stats.aggregating, 1);
    assert_eq!(stats.scheduled, 1);
    assert_eq!(stats.groups, 1);
}

#[tokio::test]
async fn expire_completed_and_archive_cap_and_age() {
    let url = unique_url("expire_archive");
    let rdb = MemoryRdb::connect(&url).await.unwrap();

    // Create a completed task with unique lock and short retention.
    let mut c = msg("q", "comp1");
    c.unique_key = "uniq_comp".into();
    c.retention = 10;
    rdb.enqueue_unique(&c, 600, Utc::now().timestamp_nanos_opt().unwrap())
        .await
        .unwrap();
    let (deq, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    rdb.mark_as_complete(&deq).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    // Unique lock was already released on mark_as_complete.
    let mut c2 = msg("q", "comp2");
    c2.unique_key = "uniq_comp".into();
    rdb.enqueue_unique(&c2, 600, Utc::now().timestamp_nanos_opt().unwrap())
        .await
        .unwrap();
    rdb.delete_task("q", "comp2").await.unwrap();

    // Archive one task with a unique lock.
    let mut a = msg("q", "arch_old");
    a.unique_key = "uniq_arch".into();
    rdb.enqueue_unique(&a, 999_999, Utc::now().timestamp_nanos_opt().unwrap())
        .await
        .unwrap();
    let (deq_a, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    rdb.archive(&deq_a, "boom", None).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    // Advance past completed retention (not past ARCHIVED_EXPIRATION).
    rdb.advance(Duration::from_secs(20));
    assert_queue_invariants(&rdb, "q");
    assert_eq!(rdb.current_stats("q").await.unwrap().completed, 0);
    assert_eq!(rdb.current_stats("q").await.unwrap().archived, 1);

    // Unique lock on archived task still held (not expired yet).
    let mut dup_arch = msg("q", "arch_dup");
    dup_arch.unique_key = "uniq_arch".into();
    assert!(matches!(
        rdb.enqueue_unique(&dup_arch, 60, Utc::now().timestamp_nanos_opt().unwrap())
            .await,
        Err(Error::DuplicateTask)
    ));

    // Advance past ARCHIVED_EXPIRATION -> archived task trimmed.
    rdb.advance(ARCHIVED_EXPIRATION + Duration::from_secs(10));
    assert_queue_invariants(&rdb, "q");
    assert_eq!(rdb.current_stats("q").await.unwrap().archived, 0);

    // Test MAX_ARCHIVE_SIZE cap directly via direct archive insertion.
    {
        let mut d = rdb.data();
        let now = d.now();
        let q = d.queues.entry("cap".into()).or_default();
        for i in 0..(MAX_ARCHIVE_SIZE + 5) {
            let mut t =
                super::state::Task::new(&msg("cap", &format!("a{i:06}")), TaskState::Archived);
            t.archived_at = Some(now + chrono::Duration::milliseconds(i));
            q.insert_task(t);
        }
    }
    assert_queue_invariants(&rdb, "cap");
    rdb.delete_expired_completed_tasks("cap", 100)
        .await
        .unwrap();
    assert_queue_invariants(&rdb, "cap");
    assert_eq!(
        rdb.current_stats("cap").await.unwrap().archived,
        MAX_ARCHIVE_SIZE
    );
    // Oldest 5 were trimmed, so a000005 is now the oldest remaining.
    let oldest = rdb
        .list_tasks("cap", TaskState::Archived, None, 0, 1)
        .await
        .unwrap();
    assert_eq!(oldest[0].msg.id, "a000005");
}

#[tokio::test]
async fn unique_lock_precedence_and_release_rules() {
    let url = unique_url("unique_rules");
    let rdb = MemoryRdb::connect(&url).await.unwrap();
    let now_ns = Utc::now().timestamp_nanos_opt().unwrap();

    let mut t1 = msg("q", "id1");
    t1.unique_key = "k1".into();
    rdb.enqueue_unique(&t1, 300, now_ns).await.unwrap();

    // Same ID + same unique_key => TaskIdConflict MUST take precedence over DuplicateTask.
    assert!(matches!(
        rdb.enqueue_unique(&t1, 300, now_ns).await,
        Err(Error::TaskIdConflict)
    ));

    // Different ID + same unique_key => DuplicateTask.
    let mut t2 = msg("q", "id2");
    t2.unique_key = "k1".into();
    assert!(matches!(
        rdb.enqueue_unique(&t2, 300, now_ns).await,
        Err(Error::DuplicateTask)
    ));

    // Retry must NOT release unique lock.
    let (deq, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    rdb.retry(
        &deq,
        Utc::now() + Duration::from_secs(60),
        "err",
        true,
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        rdb.enqueue_unique(&t2, 300, now_ns).await,
        Err(Error::DuplicateTask)
    ));

    // delete_task releases unique lock.
    rdb.delete_task("q", "id1").await.unwrap();
    assert_queue_invariants(&rdb, "q");
    rdb.enqueue_unique(&t2, 300, now_ns).await.unwrap();

    // done releases unique lock.
    let (deq2, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    rdb.done(&deq2).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    // Now id3 can acquire k1.
    let mut t3 = msg("q", "id3");
    t3.unique_key = "k1".into();
    rdb.enqueue_unique(&t3, 300, now_ns).await.unwrap();

    // delete_all releases unique lock.
    assert_eq!(
        rdb.delete_all("q", TaskState::Pending, None).await.unwrap(),
        1
    );
    assert_queue_invariants(&rdb, "q");

    // remove_queue(force=true) releases unique lock.
    let mut t4 = msg("q", "id4");
    t4.unique_key = "k1".into();
    rdb.enqueue_unique(&t4, 300, now_ns).await.unwrap();
    rdb.remove_queue("q", true).await.unwrap();
    rdb.enqueue_unique(&t4, 300, now_ns).await.unwrap();
    assert_queue_invariants(&rdb, "q");
}

#[tokio::test]
async fn aggregation_lifecycle_and_mutations_on_claimed_tasks() {
    let url = unique_url("aggregation");
    let rdb = MemoryRdb::connect(&url).await.unwrap();

    for i in 1..=4 {
        let mut m = msg("q", &format!("g{i}"));
        m.unique_key = format!("uk{i}");
        rdb.add_to_group(&m, "grp", Some(600)).await.unwrap();
    }
    assert_queue_invariants(&rdb, "q");
    assert_eq!(rdb.list_groups("q").await.unwrap(), vec!["grp"]);
    assert_eq!(rdb.group_stats("q").await.unwrap(), vec![("grp".into(), 4)]);

    // Claim 3 tasks into set1 via max_size = 3.
    let ok = rdb
        .aggregation_check(
            "q",
            "grp",
            Utc::now(),
            "set1",
            Duration::from_secs(60),
            Duration::from_secs(60),
            3,
        )
        .await
        .unwrap();
    assert!(ok);
    assert_queue_invariants(&rdb, "q");

    // QueueStats.size excludes the 3 claimed tasks (only 1 unclaimed remains),
    // while memory_usage still accounts for all 4 tasks in q.tasks.
    let stats = rdb.current_stats("q").await.unwrap();
    assert_eq!(stats.aggregating, 1);
    assert_eq!(stats.size, 1);
    assert_eq!(stats.groups, 1);
    assert_eq!(
        rdb.read_aggregation_set("q", "grp", "set1")
            .await
            .unwrap()
            .len(),
        3
    );

    // Mutate claimed tasks inside set1 via Inspector ops: delete_task, run_task, archive_task!
    rdb.delete_task("q", "g1").await.unwrap();
    assert_queue_invariants(&rdb, "q");
    rdb.run_task("q", "g2").await.unwrap();
    assert_queue_invariants(&rdb, "q");
    rdb.archive_task("q", "g3").await.unwrap();
    assert_queue_invariants(&rdb, "q");

    // set1 should now be empty (and cleaned up).
    assert!(rdb
        .read_aggregation_set("q", "grp", "set1")
        .await
        .unwrap()
        .is_empty());

    // Claim the remaining task g4 into set2, then test reclaim_stale_aggregation_sets.
    let ok2 = rdb
        .aggregation_check(
            "q",
            "grp",
            Utc::now(),
            "set2",
            Duration::ZERO,
            Duration::ZERO,
            0,
        )
        .await
        .unwrap();
    assert!(ok2);
    assert!(rdb.list_groups("q").await.unwrap().is_empty());
    assert_queue_invariants(&rdb, "q");

    // Force set2's deadline into the past and reclaim.
    {
        let mut d = rdb.data();
        let q = d.queues.get_mut("q").unwrap();
        q.aggregation_sets
            .get_mut(&("grp".into(), "set2".into()))
            .unwrap()
            .deadline = Utc::now() - chrono::Duration::seconds(1);
    }
    rdb.reclaim_stale_aggregation_sets("q").await.unwrap();
    assert_queue_invariants(&rdb, "q");
    assert_eq!(rdb.list_groups("q").await.unwrap(), vec!["grp"]);
    assert_eq!(rdb.group_stats("q").await.unwrap(), vec![("grp".into(), 1)]);

    // Claim again and delete_aggregation_set (must NOT release unique lock uk4).
    rdb.aggregation_check(
        "q",
        "grp",
        Utc::now(),
        "set3",
        Duration::ZERO,
        Duration::ZERO,
        0,
    )
    .await
    .unwrap();
    rdb.delete_aggregation_set("q", "grp", "set3")
        .await
        .unwrap();
    assert_queue_invariants(&rdb, "q");
    let mut dup4 = msg("q", "g4_dup");
    dup4.unique_key = "uk4".into();
    assert!(matches!(
        rdb.enqueue_unique(&dup4, 600, Utc::now().timestamp_nanos_opt().unwrap())
            .await,
        Err(Error::DuplicateTask)
    ));
}

#[tokio::test]
async fn memory_usage_tracks_every_mutation() {
    let url = unique_url("memory_usage");
    let rdb = MemoryRdb::connect(&url).await.unwrap();
    let now = Utc::now().timestamp();

    let s = msg("q", "s1");
    rdb.schedule(&s, now + 3600).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    // Update payload -> changes msg.encoded_len().
    rdb.update_task_payload("q", "s1", &[42u8; 200])
        .await
        .unwrap();
    assert_queue_invariants(&rdb, "q");

    // Move to pending -> dequeue -> write_result -> retry -> run_task -> dequeue -> mark_as_complete.
    rdb.run_task("q", "s1").await.unwrap();
    let (deq, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    rdb.write_result("q", "s1", &[7u8; 512]).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    rdb.retry(
        &deq,
        Utc::now() + Duration::from_secs(60),
        "long failure message",
        true,
        None,
    )
    .await
    .unwrap();
    assert_queue_invariants(&rdb, "q");

    rdb.run_task("q", "s1").await.unwrap();
    let (deq2, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let mut with_ret = deq2;
    with_ret.retention = 30;
    rdb.mark_as_complete(&with_ret).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    rdb.delete_all("q", TaskState::Completed, None)
        .await
        .unwrap();
    assert_queue_invariants(&rdb, "q");
    assert_eq!(rdb.current_stats("q").await.unwrap().memory_usage, 0);
}

#[tokio::test]
async fn advance_virtual_vs_real_clock_boundary() {
    let url = unique_url("clock_boundary");
    let rdb = MemoryRdb::connect(&url).await.unwrap();
    let now = Utc::now();

    // Enqueue + dequeue with 30s real-time lease.
    rdb.enqueue(&msg("q", "active1"), now.timestamp_nanos_opt().unwrap())
        .await
        .unwrap();
    rdb.dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap();

    // Schedule a task 60s in the future (virtual clock).
    rdb.schedule(&msg("q", "sched1"), now.timestamp() + 60)
        .await
        .unwrap();

    // Register a server, scheduler entry, and semaphore (all real-time).
    let info = pb::ServerInfo {
        host: "h".into(),
        pid: 1,
        server_id: "s1".into(),
        ..Default::default()
    };
    rdb.write_server_state(&info, &[], Duration::from_secs(30))
        .await
        .unwrap();
    rdb.write_scheduler_entries(
        "sch1",
        &[pb::SchedulerEntry {
            id: "e1".into(),
            ..Default::default()
        }],
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    assert!(rdb
        .semaphore_acquire("scope1", 1, Utc::now() + Duration::from_secs(30), "t1")
        .await
        .unwrap());

    // Advance virtual clock by 120 seconds.
    advance(&url, Duration::from_secs(120));
    assert_queue_invariants(&rdb, "q");

    // Scheduled task forwarded to Pending.
    assert_eq!(rdb.current_stats("q").await.unwrap().pending, 1);

    // Real-time resources MUST NOT have expired!
    assert!(rdb
        .list_lease_expired(Utc::now(), &["q".into()])
        .await
        .unwrap()
        .is_empty());
    assert_eq!(rdb.list_servers().await.unwrap().len(), 1);
    assert_eq!(rdb.list_scheduler_entries().await.unwrap().len(), 1);
    assert!(!rdb
        .semaphore_acquire("scope1", 1, Utc::now() + Duration::from_secs(30), "t2")
        .await
        .unwrap());

    // Releasing semaphore cleans up empty scope map.
    assert!(rdb.semaphore_release("scope1", "t1").await.unwrap());
    assert!(rdb.semaphores().is_empty());
}

#[tokio::test]
async fn extend_lease_and_list_lease_expired_index() {
    let url = unique_url("leases");
    let rdb = MemoryRdb::connect(&url).await.unwrap();
    let now_ns = Utc::now().timestamp_nanos_opt().unwrap();

    rdb.enqueue(&msg("q", "a1"), now_ns).await.unwrap();
    rdb.enqueue(&msg("q", "a2"), now_ns + 1).await.unwrap();
    rdb.dequeue_batch(&["q"], Duration::from_secs(1), 2)
        .await
        .unwrap();
    assert_queue_invariants(&rdb, "q");

    // Extend only a1 far into the future.
    rdb.extend_lease("q", &["a1".into()], Duration::from_secs(3600))
        .await
        .unwrap();
    assert_queue_invariants(&rdb, "q");

    let expired = rdb
        .list_lease_expired(Utc::now() + Duration::from_secs(10), &["q".into()])
        .await
        .unwrap();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].id, "a2");
}

#[tokio::test]
async fn scheduler_events_ordering_cap_and_pagination_overflow() {
    let url = unique_url("scheduler_events");
    let rdb = MemoryRdb::connect(&url).await.unwrap();

    // Monotonic + out-of-order timestamps.
    let base = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    rdb.record_scheduler_enqueue_event("e1", "t10", base + chrono::Duration::seconds(10))
        .await
        .unwrap();
    rdb.record_scheduler_enqueue_event("e1", "t30", base + chrono::Duration::seconds(30))
        .await
        .unwrap();
    rdb.record_scheduler_enqueue_event("e1", "t20", base + chrono::Duration::seconds(20))
        .await
        .unwrap();
    rdb.record_scheduler_enqueue_event("e1", "t05", base + chrono::Duration::seconds(5))
        .await
        .unwrap();

    let events = rdb
        .list_scheduler_enqueue_events("e1", 0, 10)
        .await
        .unwrap();
    let ids: Vec<&str> = events.iter().map(|e| e.task_id.as_str()).collect();
    assert_eq!(ids, vec!["t30", "t20", "t10", "t05"]);

    // Overflow pagination must not panic.
    let empty = rdb
        .list_scheduler_enqueue_events("e1", usize::MAX, 10)
        .await
        .unwrap();
    assert!(empty.is_empty());

    // Cap at MAX_EVENTS.
    for i in 0..(MAX_EVENTS + 25) {
        rdb.record_scheduler_enqueue_event(
            "e_cap",
            &format!("t{i}"),
            base + chrono::Duration::seconds(i),
        )
        .await
        .unwrap();
    }
    let all = rdb
        .list_scheduler_enqueue_events("e_cap", 0, (MAX_EVENTS + 100) as usize)
        .await
        .unwrap();
    assert_eq!(all.len(), MAX_EVENTS as usize);
    assert_eq!(all[0].task_id, format!("t{}", MAX_EVENTS + 24));
    assert_eq!(all.last().unwrap().task_id, "t25");
}

#[tokio::test]
async fn keyed_enqueue_coalesce_promotion_and_invariants() {
    use crate::client::CoalescePolicy;

    let url = unique_url("keyed_tasks");
    let rdb = MemoryRdb::connect(&url).await.unwrap();

    let mut m1 = msg("q", "k1");
    m1.payload = b"first".to_vec();
    let info1 = rdb
        .enqueue_keyed(&m1, "lane:1", Some(CoalescePolicy::KeepLatest))
        .await
        .unwrap();
    assert_eq!(info1.state, TaskState::Pending);
    assert_eq!(info1.concurrency_key.as_deref(), Some("lane:1"));
    assert_eq!(info1.coalesced_count, 0);
    assert_queue_invariants(&rdb, "q");

    // Second enqueue queues behind active/pending head; third coalesces into second.
    let mut m2 = msg("q", "k2");
    m2.payload = b"v1".to_vec();
    let info2 = rdb
        .enqueue_keyed(&m2, "lane:1", Some(CoalescePolicy::KeepLatest))
        .await
        .unwrap();
    assert_eq!(info2.state, TaskState::Queued);
    assert_eq!(info2.coalesced_count, 0);

    let mut m3 = msg("q", "k3");
    m3.payload = b"v2".to_vec();
    let info3 = rdb
        .enqueue_keyed(&m3, "lane:1", Some(CoalescePolicy::KeepLatest))
        .await
        .unwrap();
    assert_eq!(info3.msg.id, "k2");
    assert_eq!(info3.msg.payload, b"v2");
    assert_eq!(info3.coalesced_count, 1);

    // Non-coalescable barrier followed by keep_first coalescing.
    let m4 = msg("q", "k4");
    let info4 = rdb.enqueue_keyed(&m4, "lane:1", None).await.unwrap();
    assert_eq!(info4.state, TaskState::Queued);

    let mut m5 = msg("q", "k5");
    m5.payload = b"a".to_vec();
    let info5 = rdb
        .enqueue_keyed(&m5, "lane:1", Some(CoalescePolicy::KeepFirst))
        .await
        .unwrap();
    assert_eq!(info5.msg.id, "k5");

    let mut m6 = msg("q", "k6");
    m6.payload = b"b".to_vec();
    let info6 = rdb
        .enqueue_keyed(&m6, "lane:1", Some(CoalescePolicy::KeepFirst))
        .await
        .unwrap();
    assert_eq!(info6.msg.id, "k5");
    assert_eq!(info6.msg.payload, b"a");
    assert_eq!(info6.coalesced_count, 1);
    assert_queue_invariants(&rdb, "q");

    let by_key = rdb
        .list_by_concurrency_key("lane:1", Some("q"))
        .await
        .unwrap();
    let key_ids: Vec<&str> = by_key.iter().map(|t| t.msg.id.as_str()).collect();
    assert_eq!(key_ids, vec!["k1", "k2", "k4", "k5"]);

    // Completing head promotes k2, then k4, then k5.
    let (d1, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.id, "k1");
    assert!(rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .is_none());
    rdb.done(&d1).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    let (d2, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2.id, "k2");
    assert_eq!(d2.payload, b"v2");
    rdb.mark_as_complete(&d2).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    let (d4, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d4.id, "k4");
    rdb.archive(&d4, "err", None).await.unwrap();
    assert_queue_invariants(&rdb, "q");

    let (d5, _) = rdb
        .dequeue_with_lease(&["q"], Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d5.id, "k5");
    assert_eq!(d5.payload, b"a");
    rdb.done(&d5).await.unwrap();
    assert_queue_invariants(&rdb, "q");
    assert!(rdb
        .list_by_concurrency_key("lane:1", None)
        .await
        .unwrap()
        .is_empty());
}
