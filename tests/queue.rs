use rustclone::{model::*, queue::Queue, storage::Config};
use std::sync::Arc;
use tempfile::tempdir;

fn plan() -> Plan {
    let source = Endpoint {
        remote: None,
        root: "/src".into(),
    };
    let destination = Endpoint {
        remote: None,
        root: "/dst".into(),
    };
    let task = |action, key: &str| Task {
        sum_refresh: false,
        expected_sum: None,
        transfer: Default::default(),
        destination_key: None,
        config_digest: Config::default().fingerprint().unwrap(),
        source: source.clone(),
        destination: destination.clone(),
        action,
        object: Snapshot {
            key: key.into(),
            size: 1,
            modified: "now".into(),
            etag: None,
            version: None,
        },
    };
    let tasks = vec![task(Action::Copy, "a"), task(Action::Delete, "extra")];
    Plan {
        inventory: None,
        transfer: Default::default(),
        filters: None,
        source_key: None,
        destination_key: None,
        config_digest: Config::default().fingerprint().unwrap(),
        mode: Mode::Sync,
        source,
        destination,
        tasks,
        bytes: 1,
    }
}

#[test]
fn durable_reclaim_fencing_delete_barrier_and_retry() -> anyhow::Result<()> {
    let root = tempdir()?;
    let path = root.path().join("queue.db");
    let config = Config::default();
    let queue = Queue::open(&path, 1000, 2)?;
    let job = queue.submit(&config, &plan())?;
    let first = queue.claim(100)?.unwrap();
    assert!(queue.claim(101)?.is_none(), "delete must wait");
    assert!(queue.heartbeat(first.task_id, &first.token, 300)?);
    assert!(!queue.heartbeat(first.task_id, "stale", 400)?);
    drop(queue);
    let queue = Queue::open(&path, 1000, 2)?;
    let second = queue.claim(1400)?.unwrap();
    assert_eq!(first.task_id, second.task_id);
    assert_ne!(first.token, second.token);
    assert!(!queue.finish(first.task_id, &first.token, None, 1401)?);
    assert!(queue.finish(second.task_id, &second.token, Some("failure"), 1402)?);
    assert_eq!(queue.status(&job)?.state, "failed");
    assert!(queue.claim(9999)?.is_none());
    queue.retry(&job)?;
    let third = queue.claim(10000)?.unwrap();
    assert!(queue.finish(third.task_id, &third.token, None, 10001)?);
    let delete = queue.claim(10002)?.unwrap();
    assert_eq!(delete.task.action, Action::Delete);
    assert!(queue.finish(delete.task_id, &delete.token, None, 10003)?);
    let status = queue.status(&job)?;
    assert_eq!(status.state, "succeeded");
    assert_eq!(status.done, 2);
    Ok(())
}

#[test]
fn concurrent_claims_are_exclusive_and_expired_heartbeats_rejected() -> anyhow::Result<()> {
    let root = tempdir()?;
    let queue = Arc::new(Queue::open(&root.path().join("q.db"), 1000, 3)?);
    queue.submit(&Config::default(), &plan())?;
    let threads: Vec<_> = (0..12)
        .map(|_| {
            let queue = queue.clone();
            std::thread::spawn(move || queue.claim(0).unwrap())
        })
        .collect();
    let leases: Vec<_> = threads
        .into_iter()
        .filter_map(|t| t.join().unwrap())
        .collect();
    assert_eq!(leases.len(), 1);
    assert!(!queue.heartbeat(leases[0].task_id, &leases[0].token, 1000)?);
    assert!(!queue.finish(leases[0].task_id, &leases[0].token, None, 1000)?);
    assert!(
        queue.submit(&Config::default(), &plan()).is_err(),
        "overlap must be rejected"
    );
    Ok(())
}

#[test]
fn cancellation_invalidates_leases_and_explicitly_releases_reservation() -> anyhow::Result<()> {
    let root = tempdir()?;
    let queue = Queue::open(&root.path().join("q.db"), 1000, 3)?;
    let config = Config::default();
    let id = queue.submit(&config, &plan())?;
    let lease = queue.claim(0)?.unwrap();
    assert!(queue.cancel(&id, false).is_err());
    queue.cancel(&id, true)?;
    assert!(!queue.finish(lease.task_id, &lease.token, None, 1)?);
    assert_eq!(queue.status(&id)?.cancelled, 2);
    assert!(queue.claim(1001)?.is_none());
    assert!(queue.submit(&config, &plan()).is_ok());
    Ok(())
}

#[test]
fn multipart_journal_survives_reclaim_and_excludes_legacy_workers() -> anyhow::Result<()> {
    use rustclone::upload::{Command, MIN_PART, Part, Request};
    let temp = tempdir()?;
    let db = temp.path().join("queue.db");
    let config = Config::default();
    let mut p = plan();
    p.mode = Mode::Copy;
    p.tasks.truncate(1);
    p.tasks[0].object.size = 3 * MIN_PART;
    p.bytes = 3 * MIN_PART;
    let q = Queue::open(&db, 1000, 3)?;
    let job = q.submit(&config, &p)?;
    let lease = q.claim_with(100, true, true)?.unwrap();
    let request = |token: &str, command| Request {
        task_id: lease.task_id,
        token: token.into(),
        command,
    };
    let begin = Command::Begin {
        upload_id: "session-1".into(),
        part_size: MIN_PART,
    };
    assert!(q.upload(&request("wrong", begin.clone()), 101).is_err());
    assert!(
        q.upload(
            &request(
                &lease.token,
                Command::Begin {
                    upload_id: "bad".into(),
                    part_size: 1
                }
            ),
            101
        )
        .is_err()
    );
    q.upload(&request(&lease.token, begin), 101)?;
    let part = Part {
        size: MIN_PART,
        sha256: "a".repeat(64),
        etag: "opaque-etag".into(),
    };
    let update = Command::Part {
        upload_id: "session-1".into(),
        index: 0,
        part: part.clone(),
    };
    q.upload(&request(&lease.token, update.clone()), 101)?;
    q.upload(&request(&lease.token, update.clone()), 101)?;
    let mut different = part.clone();
    different.sha256 = "b".repeat(64);
    assert!(
        q.upload(
            &request(
                &lease.token,
                Command::Part {
                    upload_id: "session-1".into(),
                    index: 0,
                    part: different
                }
            ),
            101
        )
        .is_err()
    );
    assert!(
        q.upload(
            &request(
                &lease.token,
                Command::Part {
                    upload_id: "wrong-session".into(),
                    index: 1,
                    part: part.clone()
                }
            ),
            101
        )
        .is_err()
    );
    assert!(
        q.upload(
            &request(
                &lease.token,
                Command::Part {
                    upload_id: "session-1".into(),
                    index: 3,
                    part: part.clone()
                }
            ),
            101
        )
        .is_err()
    );
    drop(q);
    let q = Queue::open(&db, 1000, 3)?;
    assert!(
        q.claim_for(1101, true)?.is_none(),
        "protocol 3 cannot claim persisted multipart work"
    );
    let next = q.claim_with(1102, true, true)?.unwrap();
    assert_eq!(next.task_id, lease.task_id);
    assert_eq!(next.attempt, 2);
    assert!(
        q.upload(
            &request(
                &lease.token,
                Command::Reset {
                    upload_id: "session-1".into()
                }
            ),
            1103
        )
        .is_err()
    );
    let cp = q
        .upload(&request(&next.token, Command::Load), 1103)?
        .unwrap();
    assert_eq!(cp.upload_id, "session-1");
    assert_eq!(cp.parts[&0], part);
    assert!(
        q.upload(
            &request(
                &next.token,
                Command::Reset {
                    upload_id: "other".into()
                }
            ),
            1103
        )
        .is_err()
    );
    q.upload(
        &request(
            &next.token,
            Command::Reset {
                upload_id: "session-1".into(),
            },
        ),
        1103,
    )?;
    assert!(
        q.upload(&request(&next.token, Command::Load), 1103)?
            .is_none()
    );
    assert!(q.finish(next.task_id, &next.token, None, 1103)?);
    assert_eq!(q.status(&job)?.state, "succeeded");
    Ok(())
}
