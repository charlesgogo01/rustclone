use crate::{model::*, storage::Config};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    path::Path,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

pub struct Queue {
    conn: Mutex<Connection>,
    path: Option<std::path::PathBuf>,
    pub lease_ms: i64,
    max_attempts: u32,
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_millis() as i64
}

#[derive(Clone, Copy, Default)]
pub struct WorkerFeatures {
    pub moves: bool,
    pub resume: bool,
    pub crypt: bool,
    pub transfer: bool,
    pub update: bool,
    pub comparison: bool,
    pub stored_hashes: bool,
    pub cloud_hashes: bool,
    pub check: bool,
    pub check_reports: bool,
    pub sum_checks: bool,
    pub default_comparison: bool,
    pub extended_hashes: bool,
    pub obs: bool,
    pub file_jobs: bool,
}
impl Queue {
    pub fn open(path: &Path, lease_ms: i64, max_attempts: u32) -> Result<Self> {
        ensure!(
            lease_ms >= 300 && max_attempts > 0,
            "invalid lease duration or attempts"
        );
        let conn = Connection::open(path)?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, plan TEXT NOT NULL, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS check_generations (job_id TEXT PRIMARY KEY REFERENCES jobs(id), generation INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS sum_entries (job_id TEXT NOT NULL REFERENCES jobs(id),key TEXT NOT NULL,digest TEXT NOT NULL,consumed INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(job_id,key)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS sum_pending ON sum_entries(job_id,consumed,key);
            CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id), body TEXT NOT NULL,
                action TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                token TEXT, deadline INTEGER, ready INTEGER NOT NULL DEFAULT 0, error TEXT, receipt TEXT);
            CREATE TABLE IF NOT EXISTS uploads (task_id INTEGER PRIMARY KEY REFERENCES tasks(id), upload_id TEXT NOT NULL, part_size INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS upload_parts (task_id INTEGER NOT NULL REFERENCES uploads(task_id), part_index INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY(task_id,part_index));
            CREATE TABLE IF NOT EXISTS streaming_jobs (job_id TEXT PRIMARY KEY REFERENCES jobs(id));
            CREATE TABLE IF NOT EXISTS scan_errors (job_id TEXT PRIMARY KEY REFERENCES jobs(id),error TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS job_limits (job_id TEXT PRIMARY KEY,max_active INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS scan_inputs (job_id TEXT NOT NULL,path TEXT NOT NULL,state TEXT NOT NULL,metadata TEXT,rows INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(job_id,path));
            CREATE TABLE IF NOT EXISTS scan_refs (job_id TEXT NOT NULL,path TEXT NOT NULL,PRIMARY KEY(job_id,path));
            CREATE TABLE IF NOT EXISTS planning_jobs (id TEXT PRIMARY KEY REFERENCES jobs(id), token TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS manifest_keys (job_id TEXT NOT NULL REFERENCES jobs(id), side INTEGER NOT NULL, key TEXT NOT NULL, PRIMARY KEY(job_id,side,key)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS task_claim ON tasks(state, ready, id);
            CREATE INDEX IF NOT EXISTS task_job ON tasks(job_id, action, state);
            CREATE INDEX IF NOT EXISTS job_state ON jobs(state,id);
            CREATE INDEX IF NOT EXISTS task_job_state_id ON tasks(job_id,state,id);")?;
        let has_receipt = conn
            .prepare("PRAGMA table_info(tasks)")?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<std::result::Result<Vec<_>, _>>()?
            .iter()
            .any(|n| n == "receipt");
        if !has_receipt {
            conn.execute_batch("ALTER TABLE tasks ADD COLUMN receipt TEXT")?;
        }
        let columns = conn
            .prepare("PRAGMA table_info(tasks)")?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if !columns.iter().any(|c| c == "comparison_receipt") {
            conn.execute_batch("ALTER TABLE tasks ADD COLUMN comparison_receipt TEXT")?;
        }
        if !columns.iter().any(|c| c == "skipped") {
            conn.execute_batch("ALTER TABLE tasks ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0")?;
        }
        if !columns.iter().any(|c| c == "check_result") {
            conn.execute_batch("ALTER TABLE tasks ADD COLUMN check_result TEXT")?;
        }
        let canonical = path.canonicalize().ok();
        Ok(Self {
            path: canonical,
            conn: Mutex::new(conn),
            lease_ms,
            max_attempts,
        })
    }

    pub(crate) fn coordinator_lock(&self) -> Result<std::fs::File> {
        let path = self
            .path
            .as_ref()
            .context("coordinator requires a file-backed queue")?;
        let mut name = path.as_os_str().to_os_string();
        name.push(".coordinator.lock");
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(std::path::PathBuf::from(name))?;
        file.try_lock()
            .map_err(|e| anyhow::anyhow!("another coordinator owns this queue: {e}"))?;
        Ok(file)
    }

    pub fn submit(&self, config: &Config, plan: &Plan) -> Result<String> {
        ensure!(
            plan.config_digest == config.fingerprint()?,
            "job configuration mismatch"
        );
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        Self::reserve(&tx, config, plan)?;
        let id = Uuid::new_v4().to_string();
        let mut header = plan.clone();
        header.tasks.clear();
        tx.execute(
            "INSERT INTO jobs VALUES (?1, ?2, ?3)",
            params![
                id,
                serde_json::to_string(&header)?,
                if plan.tasks.is_empty() {
                    "succeeded"
                } else {
                    "running"
                }
            ],
        )?;
        for task in &plan.tasks {
            ensure!(
                task.transfer == plan.transfer,
                "task transfer policy differs from its plan"
            );
            for endpoint in [&task.source, &task.destination] {
                ensure!(
                    !endpoint
                        .remote
                        .as_ref()
                        .is_some_and(|name| config.crypts.contains_key(name)),
                    "crypt task endpoints must be normalized before submission"
                );
            }
            ensure!(
                (plan.mode.is_move() && task.action == Action::MoveCopy)
                    || (!plan.mode.is_move()
                        && !matches!(task.action, Action::MoveCopy | Action::RemoveSource)),
                "invalid initial task phase"
            );
            let action = match task.action {
                Action::Copy => "copy",
                Action::Check => "check",
                Action::CheckExtra => "check_extra",
                Action::SumCheck => "sum_check",
                Action::SumMissing => "sum_missing",
                Action::Delete => "delete",
                Action::MoveCopy => "move_copy",
                Action::RemoveSource => {
                    unreachable!("source removals are created from verified copies")
                }
            };
            tx.execute(
                "INSERT INTO tasks(job_id,body,action) VALUES (?1,?2,?3)",
                params![id, serde_json::to_string(task)?, action],
            )?;
        }
        tx.commit()?;
        Ok(id)
    }

    fn reserve(tx: &rusqlite::Transaction<'_>, config: &Config, plan: &Plan) -> Result<()> {
        // Keep endpoint reservations even after a failure: a stale process may still be finishing IO.
        // Release reservations on success or explicit cancellation after old workers are stopped.
        {
            let mut stmt =
                tx.prepare("SELECT plan FROM jobs WHERE state NOT IN ('succeeded','cancelled')")?;
            for row in stmt.query_map([], |r| r.get::<_, String>(0))? {
                let old: Plan = serde_json::from_str(&row?)?;
                let conflict =
                    |a: &Endpoint, b: &Endpoint| -> Result<bool> { config.endpoints_overlap(a, b) };
                ensure!(
                    !conflict(&plan.destination_scope(), &old.destination_scope())?
                        && !conflict(&plan.destination_scope(), &old.source_scope())?
                        && !conflict(&plan.source_scope(), &old.destination_scope())?
                        && (!(plan.mode.is_move() || old.mode.is_move())
                            || !conflict(&plan.source_scope(), &old.source_scope())?),
                    "job overlaps a reserved endpoint"
                );
            }
        }
        Ok(())
    }

    pub fn claim(&self, now: i64) -> Result<Option<Lease>> {
        self.claim_for(now, true)
    }
    pub fn claim_for(&self, now: i64, supports_move: bool) -> Result<Option<Lease>> {
        self.claim_with(now, supports_move, false)
    }
    pub fn claim_with(
        &self,
        now: i64,
        supports_move: bool,
        supports_resume: bool,
    ) -> Result<Option<Lease>> {
        self.claim_features(now, supports_move, supports_resume, false)
    }
    pub fn claim_features(
        &self,
        now: i64,
        supports_move: bool,
        supports_resume: bool,
        supports_crypt: bool,
    ) -> Result<Option<Lease>> {
        self.claim_supported(now, supports_move, supports_resume, supports_crypt, false)
    }
    pub fn claim_supported(
        &self,
        now: i64,
        supports_move: bool,
        supports_resume: bool,
        supports_crypt: bool,
        supports_transfer: bool,
    ) -> Result<Option<Lease>> {
        self.claim_policies(
            now,
            supports_move,
            supports_resume,
            supports_crypt,
            supports_transfer,
            false,
        )
    }
    pub fn claim_policies(
        &self,
        now: i64,
        supports_move: bool,
        supports_resume: bool,
        supports_crypt: bool,
        supports_transfer: bool,
        supports_update: bool,
    ) -> Result<Option<Lease>> {
        self.claim_capabilities(
            now,
            WorkerFeatures {
                moves: supports_move,
                resume: supports_resume,
                crypt: supports_crypt,
                transfer: supports_transfer,
                update: supports_update,
                comparison: false,
                stored_hashes: false,
                cloud_hashes: false,
                check: false,
                check_reports: false,
                sum_checks: false,
                default_comparison: false,
                extended_hashes: false,
                obs: false,
                file_jobs: false,
            },
        )
    }
    pub fn claim_capabilities(&self, now: i64, features: WorkerFeatures) -> Result<Option<Lease>> {
        Ok(self.claim_partition(now, features, false)?.pop())
    }
    /// Lease a bounded group in one transaction; each file keeps its own token and result.
    pub fn claim_partition(
        &self,
        now: i64,
        features: WorkerFeatures,
        batch: bool,
    ) -> Result<Vec<Lease>> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute("UPDATE tasks SET check_result=CASE WHEN attempts>=?1 AND COALESCE(json_extract(body,'$.transfer.check.reports'),0)=1 THEN json_object('category','error','message','worker lease expired') ELSE NULL END, state=CASE WHEN attempts>=?1 THEN 'failed' ELSE 'pending' END,
                    token=NULL, deadline=NULL, error='worker lease expired' WHERE state='running' AND deadline<=?2", params![self.max_attempts, now])?;
        tx.execute("UPDATE jobs SET state='failed' WHERE state='running' AND EXISTS(SELECT 1 FROM tasks WHERE tasks.job_id=jobs.id AND tasks.state='failed') AND (json_type(plan,'$.transfer.check') IS NULL OR NOT EXISTS(SELECT 1 FROM tasks WHERE tasks.job_id=jobs.id AND tasks.state IN ('pending','running')))", [])?;
        let mut leases = Vec::new();
        if let Some(first) = self.claim_one(&tx, now, features, None, None)? {
            let mut bytes = first.task.object.size;
            let job = first.job_id.clone();
            let schedule = first.task.transfer.file_jobs.clone();
            leases.push(first);
            if batch
                && features.file_jobs
                && let Some(schedule) = schedule
            {
                schedule.validate()?;
                let pending: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM tasks WHERE job_id=?1 AND state='pending'",
                    [&job],
                    |r| r.get(0),
                )?;
                // Preserve enough independent partitions for other worker slots and machines.
                let files = (u64::try_from(pending)? + 1)
                    .div_ceil(256)
                    .clamp(1, u64::from(schedule.batch_files));
                while leases.len() < files as usize && bytes < schedule.batch_bytes {
                    let remaining = i64::try_from(schedule.batch_bytes - bytes)?;
                    let Some(next) =
                        self.claim_one(&tx, now, features, Some(&job), Some(remaining))?
                    else {
                        break;
                    };
                    bytes = bytes
                        .checked_add(next.task.object.size)
                        .context("partition size overflow")?;
                    leases.push(next);
                }
            }
        }
        tx.commit()?;
        Ok(leases)
    }
    fn claim_one(
        &self,
        tx: &rusqlite::Transaction<'_>,
        now: i64,
        features: WorkerFeatures,
        job: Option<&str>,
        remaining: Option<i64>,
    ) -> Result<Option<Lease>> {
        type ClaimRow = (i64, String, String, u32, Option<String>, Option<String>);
        let selected: Option<ClaimRow> = tx.query_row(
            "SELECT t.id,t.job_id,t.body,t.attempts,t.receipt,t.comparison_receipt FROM jobs j JOIN tasks t ON t.id=(
                SELECT candidate.id FROM tasks candidate WHERE candidate.job_id=j.id
                AND candidate.state='pending' AND candidate.ready<=?1
                AND (?2 OR candidate.action NOT IN ('move_copy','remove_source'))
                AND (?3 OR NOT EXISTS(SELECT 1 FROM uploads u WHERE u.task_id=candidate.id))
                AND (?5 OR json_type(candidate.body,'$.transfer') IS NULL)
                AND (?6 OR COALESCE(json_extract(candidate.body,'$.transfer.update'),0)=0)
                AND (?7 OR (COALESCE(json_extract(candidate.body,'$.transfer.checksum'),0)=0 AND json_type(candidate.body,'$.transfer.modify_window') IS NULL))
                AND (?8 OR COALESCE(json_extract(candidate.body,'$.transfer.stored_hashes'),0)=0)
                AND (?9 OR COALESCE(json_extract(candidate.body,'$.transfer.cloud_hashes'),0)=0)
                AND (?10 OR (json_type(candidate.body,'$.transfer.check') IS NULL AND candidate.action!='check_extra'))
                AND (?11 OR COALESCE(json_extract(candidate.body,'$.transfer.check.reports'),0)=0)
                AND (?12 OR (json_type(candidate.body,'$.transfer.check.checkfile') IS NULL AND candidate.action NOT IN ('sum_check','sum_missing')))
                AND (?13 OR COALESCE(json_extract(candidate.body,'$.transfer.native_default'),0)=0)
                AND (?14 OR COALESCE(json_extract(candidate.body,'$.transfer.extended_hashes'),0)=0)
                AND (?15 OR COALESCE(json_extract(candidate.body,'$.transfer.obs'),0)=0)
                AND (?16 OR json_type(candidate.body,'$.transfer.file_jobs') IS NULL)
                AND (?18 IS NULL OR json_extract(candidate.body,'$.object.size')<=?18)
                AND (?4 OR (COALESCE(json_extract(candidate.body,'$.source.remote'),'') NOT LIKE '@crypt/%' AND COALESCE(json_extract(candidate.body,'$.destination.remote'),'') NOT LIKE '@crypt/%'))
                AND (candidate.action NOT IN ('delete','remove_source') OR (NOT EXISTS(SELECT 1 FROM planning_jobs scan WHERE scan.id=j.id) AND NOT EXISTS(
                    SELECT 1 FROM tasks unfinished WHERE unfinished.job_id=j.id
                    AND unfinished.action NOT IN ('delete','remove_source') AND unfinished.state!='done')))
                ORDER BY candidate.id LIMIT 1)
             WHERE j.state IN ('running','scanning') AND (COALESCE((SELECT max_active FROM job_limits WHERE job_id=j.id),(SELECT max_active FROM job_limits WHERE job_id='*'),-1)<0 OR (SELECT COUNT(*) FROM tasks active WHERE active.job_id=j.id AND active.state='running')<COALESCE((SELECT max_active FROM job_limits WHERE job_id=j.id),(SELECT max_active FROM job_limits WHERE job_id='*'),-1)) AND (?17 IS NULL OR j.id=?17) ORDER BY t.id LIMIT 1",params![now,features.moves,features.resume,features.crypt,features.transfer,features.update,features.comparison,features.stored_hashes,features.cloud_hashes,features.check,features.check_reports,features.sum_checks,features.default_comparison,features.extended_hashes,features.obs,features.file_jobs,job,remaining],
             |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
        let result = if let Some((task_id, job_id, body, attempts, receipt, compared)) = selected {
            let token = Uuid::new_v4().to_string();
            tx.execute("UPDATE tasks SET state='running', attempts=attempts+1, token=?1, deadline=?2 WHERE id=?3", params![token, now+self.lease_ms, task_id])?;
            Some(Lease {
                task_id,
                job_id,
                token,
                attempt: attempts + 1,
                task: serde_json::from_str(&body)?,
                receipt: receipt.map(|s| serde_json::from_str(&s)).transpose()?,
                comparison_receipt: compared.map(|s| serde_json::from_str(&s)).transpose()?,
            })
        } else {
            None
        };
        Ok(result)
    }

    pub fn heartbeat(&self, id: i64, token: &str, now: i64) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        Ok(conn.execute("UPDATE tasks SET deadline=?1 WHERE id=?2 AND token=?3 AND state='running' AND deadline>?4", params![now+self.lease_ms, id, token, now])? == 1)
    }

    pub fn finish(&self, id: i64, token: &str, error: Option<&str>, now: i64) -> Result<bool> {
        self.finish_verified(id, token, error, None, now)
    }
    pub fn finish_verified(
        &self,
        id: i64,
        token: &str,
        error: Option<&str>,
        receipt: Option<&CopyReceipt>,
        now: i64,
    ) -> Result<bool> {
        self.finish_outcome(
            id,
            token,
            error,
            &crate::comparison::Outcome::from_receipt(receipt.cloned()),
            now,
        )
    }
    pub fn finish_outcome(
        &self,
        id: i64,
        token: &str,
        error: Option<&str>,
        outcome: &crate::comparison::Outcome,
        now: i64,
    ) -> Result<bool> {
        let receipt = outcome.receipt.as_ref();
        let compared = outcome.comparison_receipt.as_ref();
        let skipped = outcome.skipped;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let row: Option<(String, u32, String)> = tx.query_row("SELECT job_id,attempts,body FROM tasks WHERE id=?1 AND token=?2 AND state='running' AND deadline>?3", params![id, token, now], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((job_id, attempts, body)) = row else {
            return Ok(false);
        };
        let task: Task = serde_json::from_str(&body)?;
        if task.transfer.check.as_ref().is_some_and(|s| s.reports) {
            outcome
                .check_result
                .as_ref()
                .context("structured check result missing")?
                .validate(&task, error)?;
        } else {
            ensure!(
                outcome.check_result.is_none(),
                "check result supplied for legacy or non-check task"
            );
        }
        if task.action == Action::MoveCopy && error.is_none() {
            if let Some(receipt) = receipt {
                ensure!(
                    compared.is_none() && !skipped,
                    "verified move has inconsistent outcome fields"
                );
                receipt.validate(task.object.size)?;
            } else if let Some(compared) = compared {
                ensure!(
                    skipped,
                    "comparison move must mark the skipped data transfer"
                );
                compared.validate(&task)?;
            } else {
                ensure!(
                    skipped && task.transfer.ignore_existing,
                    "successful move copy requires a verification, comparison proof or ignore-existing skip"
                );
            }
            if receipt.is_some() || compared.is_some() {
                let mut remove = task.clone();
                remove.action = Action::RemoveSource;
                tx.execute("INSERT INTO tasks(job_id,body,action,receipt,comparison_receipt) VALUES(?1,?2,'remove_source',?3,?4)",params![job_id,serde_json::to_string(&remove)?,receipt.map(serde_json::to_string).transpose()?,compared.map(serde_json::to_string).transpose()?])?;
            }
        } else {
            if task.transfer.file_jobs.is_some() && task.action == Action::Copy && error.is_none() {
                if let Some(receipt) = receipt {
                    ensure!(
                        !skipped && compared.is_none(),
                        "filesystem copy receipt conflicts with a skip"
                    );
                    receipt.validate(task.object.size)?;
                } else {
                    ensure!(
                        skipped,
                        "filesystem copy needs verified bytes or a valid skip"
                    );
                }
            } else {
                ensure!(
                    receipt.is_none(),
                    "receipt supplied for an invalid task phase or failed copy"
                );
            }
            if let Some(compared) = compared {
                ensure!(
                    task.transfer.native_default
                        && task.action == Action::Copy
                        && error.is_none()
                        && skipped,
                    "comparison receipt supplied for an invalid task phase"
                );
                compared.validate(&task)?;
            }
            ensure!(
                !skipped
                    || (error.is_none()
                        && task.action == Action::Copy
                        && (task.transfer.native_default
                            || task.transfer.ignore_existing
                            || task.transfer.size_only
                            || task.transfer.update
                            || task.transfer.extended())
                        && (!task.transfer.ignore_times || task.transfer.ignore_existing)),
                "skipped outcome requires an effective skip policy"
            );
        }
        let state = if error.is_none() {
            "done"
        } else if attempts >= self.max_attempts {
            "failed"
        } else {
            "pending"
        };
        let ready = now + (1_i64 << attempts.min(5)) * 1000;
        tx.execute(
            "UPDATE tasks SET state=?1,token=NULL,deadline=NULL,error=?2,ready=?3,receipt=COALESCE(?5,receipt),comparison_receipt=COALESCE(?6,comparison_receipt),skipped=?7,check_result=?8 WHERE id=?4",
            params![
                state,
                error.map(|s| s.chars().take(2048).collect::<String>()),
                ready,
                id,
                receipt.map(serde_json::to_string).transpose()?,
                compared.map(serde_json::to_string).transpose()?,skipped,outcome.check_result.as_ref().map(serde_json::to_string).transpose()?
            ],
        )?;
        tx.execute(
            "UPDATE jobs SET state=CASE
            WHEN json_type(plan,'$.transfer.check') IS NOT NULL AND EXISTS(SELECT 1 FROM tasks WHERE job_id=?1 AND state IN ('pending','running')) THEN 'running'
            WHEN EXISTS(SELECT 1 FROM tasks WHERE job_id=?1 AND state='failed') THEN 'failed'
            WHEN EXISTS(SELECT 1 FROM planning_jobs WHERE id=?1) THEN 'scanning'
            WHEN NOT EXISTS(SELECT 1 FROM tasks WHERE job_id=?1 AND state!='done') THEN 'succeeded'
            ELSE 'running' END WHERE id=?1 AND state IN ('running','scanning')",
            [&job_id],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn status(&self, id: &str) -> Result<JobStatus> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let state = conn
            .query_row("SELECT state FROM jobs WHERE id=?1", [id], |r| r.get(0))
            .optional()?
            .context("job not found")?;
        let scanning = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM planning_jobs WHERE id=?1)",
            [id],
            |r| r.get(0),
        )?;
        let scan_error = conn
            .query_row("SELECT error FROM scan_errors WHERE job_id=?1", [id], |r| {
                r.get(0)
            })
            .optional()?;
        let limit:i64=conn.query_row("SELECT COALESCE((SELECT max_active FROM job_limits WHERE job_id=?1),(SELECT max_active FROM job_limits WHERE job_id='*'),-1)",[id],|r|r.get(0))?;
        let mut out = JobStatus {
            concurrency_limit: if limit < 0 {
                None
            } else {
                Some(limit as usize)
            },
            scanning,
            scan_error,
            id: id.into(),
            state,
            pending: 0,
            running: 0,
            done: 0,
            failed: 0,
            cancelled: 0,
            errors: vec![],
            skipped: conn.query_row(
                "SELECT COUNT(*) FROM tasks WHERE job_id=?1 AND skipped=1",
                [id],
                |r| r.get::<_, i64>(0),
            )? as u64,
        };
        let mut stmt =
            conn.prepare("SELECT state,COUNT(*) FROM tasks WHERE job_id=?1 GROUP BY state")?;
        for row in stmt.query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))? {
            let (state, count) = row?;
            let count = count as u64;
            match state.as_str() {
                "pending" => out.pending = count,
                "running" => out.running = count,
                "done" => out.done = count,
                "failed" => out.failed = count,
                "cancelled" => out.cancelled = count,
                _ => (),
            }
        }
        let mut stmt = conn.prepare(
            "SELECT error FROM tasks WHERE job_id=?1 AND error IS NOT NULL ORDER BY id LIMIT 10",
        )?;
        out.errors = stmt
            .query_map([id], |r| r.get(0))?
            .collect::<std::result::Result<_, _>>()?;
        if let Some(error) = &out.scan_error {
            out.errors.insert(0, error.clone());
        }
        Ok(out)
    }

    /// A bounded page from one completed generation; retries invalidate cursors.
    pub fn check_page(
        &self,
        id: &str,
        after: i64,
        generation: Option<u64>,
    ) -> Result<crate::checking::Page> {
        ensure!(after >= 0, "invalid check result cursor");
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        ensure!(
            after == 0 || generation.is_some(),
            "check continuation requires a generation"
        );
        let (state, plan, current): (String, String, i64) = conn.query_row(
            "SELECT j.state,j.plan,COALESCE(g.generation,0) FROM jobs j LEFT JOIN check_generations g ON g.job_id=j.id WHERE j.id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let current = u64::try_from(current)?;
        let plan: Plan = serde_json::from_str(&plan)?;
        ensure!(
            plan.mode == Mode::Check && plan.transfer.check.as_ref().is_some_and(|s| s.reports),
            "job does not contain structured check results"
        );
        ensure!(
            generation.is_none_or(|g| g == current),
            "check generation changed; restart report export"
        );
        ensure!(
            matches!(state.as_str(), "succeeded" | "failed"),
            "check job must finish before exporting reports"
        );
        let mut statement=conn.prepare("SELECT id,body,check_result,error,state FROM tasks WHERE job_id=?1 AND id>?2 ORDER BY id LIMIT 257")?;
        let mut rows = statement.query(params![id, after])?;
        let mut entries = Vec::with_capacity(256);
        let mut next = None;
        while let Some(row) = rows.next()? {
            if entries.len() == 256 {
                next = entries.last().map(|e: &crate::checking::Entry| e.task_id);
                break;
            }
            let task: Task = serde_json::from_str(&row.get::<_, String>(1)?)?;
            let result: crate::checking::Observation = serde_json::from_str(
                &row.get::<_, Option<String>>(2)?
                    .context("terminal check result missing")?,
            )?;
            let error: Option<String> = row.get(3)?;
            let state: String = row.get(4)?;
            ensure!(
                matches!(state.as_str(), "done" | "failed"),
                "check job still has unfinished tasks"
            );
            result.validate(&task, error.as_deref())?;
            entries.push(crate::checking::Entry {
                task_id: row.get(0)?,
                key: task.object.key,
                result,
            });
        }
        Ok(crate::checking::Page {
            generation: current,
            entries,
            next,
        })
    }
    pub(crate) fn materialized_plan(&self, id: &str) -> Result<Plan> {
        let mut plan = self.header(id)?;
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let mut query = conn.prepare("SELECT body FROM tasks WHERE job_id=?1 ORDER BY id")?;
        plan.tasks = query
            .query_map([id], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect::<Result<Vec<_>>>()?;
        Ok(plan)
    }
    pub(crate) fn header(&self, id: &str) -> Result<Plan> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        Ok(serde_json::from_str(&conn.query_row(
            "SELECT plan FROM jobs WHERE id=?1",
            [id],
            |r| r.get::<_, String>(0),
        )?)?)
    }
    pub(crate) fn materialize(&self, id: &str) -> Result<Plan> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let mut plan: Plan = serde_json::from_str(&conn.query_row(
            "SELECT plan FROM jobs WHERE id=?1",
            [id],
            |r| r.get::<_, String>(0),
        )?)?;
        plan.tasks = conn
            .prepare("SELECT body FROM tasks WHERE job_id=?1 ORDER BY id")?
            .query_map([id], |r| r.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect::<Result<Vec<_>>>()?;
        Ok(plan)
    }
    pub fn retry(&self, id: &str) -> Result<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let state: String =
            tx.query_row("SELECT state FROM jobs WHERE id=?1", [id], |r| r.get(0))?;
        ensure!(state == "failed", "only failed jobs can be retried");
        ensure!(
            !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM scan_errors WHERE job_id=?1)",
                [id],
                |r| r.get::<_, bool>(0)
            )?,
            "scan did not complete; stop workers, cancel this job and resubmit to rescan"
        );
        tx.execute("UPDATE tasks SET state='pending',attempts=0,token=NULL,deadline=NULL,ready=0,error=NULL,check_result=NULL,body=CASE WHEN action IN ('sum_check','sum_missing') THEN json_set(body,'$.sum_refresh',json('true')) ELSE body END WHERE job_id=?1 AND state='failed'", [id])?;
        tx.execute("INSERT INTO check_generations(job_id,generation) VALUES(?1,1) ON CONFLICT(job_id) DO UPDATE SET generation=generation+1",[id])?;
        tx.execute("UPDATE jobs SET state='running' WHERE id=?1", [id])?;
        tx.commit()?;
        Ok(())
    }

    /// Operator must stop and drain the old workers before releasing destination reservations.
    pub fn cancel(&self, id: &str, workers_stopped: bool) -> Result<()> {
        ensure!(
            workers_stopped,
            "stop old workers and their subprocesses before releasing the target"
        );
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let state: String =
            tx.query_row("SELECT state FROM jobs WHERE id=?1", [id], |r| r.get(0))?;
        ensure!(state != "succeeded", "job already succeeded");
        tx.execute("UPDATE tasks SET state='cancelled',token=NULL,deadline=NULL WHERE job_id=?1 AND state!='done'",[id])?;
        tx.execute("UPDATE jobs SET state='cancelled' WHERE id=?1", [id])?;
        tx.execute("DELETE FROM planning_jobs WHERE id=?1", [id])?;
        tx.commit()?;
        Ok(())
    }
}

impl Queue {
    /// Upload state is bound to a live task lease, never to caller-supplied paths.
    pub fn upload(
        &self,
        request: &crate::upload::Request,
        now: i64,
    ) -> Result<Option<crate::upload::Checkpoint>> {
        use crate::upload::{Checkpoint, Command, Part};
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let body:Option<String>=tx.query_row("SELECT body FROM tasks WHERE id=?1 AND token=?2 AND state='running' AND deadline>?3",params![request.task_id,request.token,now],|r|r.get(0)).optional()?;
        let task: Task = serde_json::from_str(&body.context("multipart task lease lost")?)?;
        ensure!(
            matches!(task.action, Action::Copy | Action::MoveCopy)
                && task.object.size >= 2 * crate::upload::MIN_PART,
            "multipart checkpoint requires a large copy task"
        );
        let existing: Option<(String, u64)> = tx
            .query_row(
                "SELECT upload_id,part_size FROM uploads WHERE task_id=?1",
                [request.task_id],
                |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64)),
            )
            .optional()?;
        let result = match &request.command {
            Command::Load | Command::Begin { .. } => {
                let state = if let Some(state) = existing {
                    Some(state)
                } else if let Command::Begin {
                    upload_id,
                    part_size,
                } = &request.command
                {
                    crate::upload::validate_id(upload_id)?;
                    ensure!(
                        *part_size == crate::upload::part_size(task.object.size)?,
                        "invalid upload part size"
                    );
                    tx.execute(
                        "INSERT INTO uploads(task_id,upload_id,part_size) VALUES(?1,?2,?3)",
                        params![request.task_id, upload_id, i64::try_from(*part_size)?],
                    )?;
                    Some((upload_id.clone(), *part_size))
                } else {
                    None
                };
                state.map(|(upload_id,part_size)|->Result<Checkpoint>{
                    let mut statement=tx.prepare("SELECT part_index,body FROM upload_parts WHERE task_id=?1 ORDER BY part_index")?;
                    let parts=statement.query_map([request.task_id],|r|Ok((r.get::<_,u32>(0)?,r.get::<_,String>(1)?)))?.map(|row| {let (i,body)=row?;Ok((i,serde_json::from_str::<Part>(&body)?))}).collect::<Result<_>>()?;
                    Ok(Checkpoint{upload_id,part_size,parts})
                }).transpose()?
            }
            Command::Part {
                upload_id,
                index,
                part,
            } => {
                let (id, chunk) = existing.context("multipart checkpoint missing")?;
                ensure!(id == *upload_id, "multipart upload identifier changed");
                crate::upload::validate_part(task.object.size, chunk, *index, part)?;
                let old: Option<String> = tx
                    .query_row(
                        "SELECT body FROM upload_parts WHERE task_id=?1 AND part_index=?2",
                        params![request.task_id, index],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(old) = old {
                    ensure!(
                        serde_json::from_str::<Part>(&old)? == *part,
                        "acknowledged multipart part is immutable"
                    );
                } else {
                    tx.execute(
                        "INSERT INTO upload_parts(task_id,part_index,body) VALUES(?1,?2,?3)",
                        params![request.task_id, index, serde_json::to_string(part)?],
                    )?;
                }
                None
            }
            Command::Reset { upload_id } => {
                if let Some((id, _)) = existing {
                    ensure!(id == *upload_id, "multipart upload identifier changed");
                    tx.execute(
                        "DELETE FROM upload_parts WHERE task_id=?1",
                        [request.task_id],
                    )?;
                    tx.execute("DELETE FROM uploads WHERE task_id=?1", [request.task_id])?;
                }
                None
            }
        };
        tx.commit()?;
        Ok(result)
    }
}

/// A private planning token owns an unpublished job. Pending rows are never leased
/// until the entire scan is validated and the job is atomically activated.
pub(crate) struct Planning {
    queue: std::sync::Arc<Queue>,
    pub(crate) header: Plan,
    id: String,
    token: String,
    closed: bool,
    sources: usize,
    deletes: usize,
    bytes: u64,
}
impl Queue {
    pub(crate) async fn begin_planning(
        self: &std::sync::Arc<Self>,
        config: &Config,
        header: Plan,
    ) -> Result<Planning> {
        ensure!(
            header.tasks.is_empty() && header.config_digest == config.fingerprint()?,
            "invalid manifest header"
        );
        let queue = self.clone();
        let config = config.clone();
        tokio::task::spawn_blocking(move || {
            let id = Uuid::new_v4().to_string();
            let token = Uuid::new_v4().to_string();
            {
                let mut conn = queue
                    .conn
                    .lock()
                    .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
                let tx =
                    conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                Self::reserve(&tx, &config, &header)?;
                tx.execute(
                    "INSERT INTO jobs VALUES(?1,?2,?3)",
                    params![
                        id,
                        serde_json::to_string(&header)?,
                        if config.streaming {
                            "scanning"
                        } else {
                            "planning"
                        }
                    ],
                )?;
                if config.streaming {
                    tx.execute("INSERT INTO streaming_jobs VALUES(?1)", [&id])?;
                }
                tx.execute(
                    "INSERT INTO planning_jobs VALUES(?1,?2)",
                    params![id, token],
                )?;
                tx.commit()?;
            }
            Ok::<_, anyhow::Error>(Planning {
                queue,
                header,
                id,
                token,
                closed: false,
                sources: 0,
                deletes: 0,
                bytes: 0,
            })
        })
        .await?
    }
    fn append_manifest(
        &self,
        id: &str,
        token: &str,
        header: &Plan,
        source: bool,
        objects: Vec<Snapshot>,
    ) -> Result<usize> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        ensure!(tx.query_row("SELECT EXISTS(SELECT 1 FROM planning_jobs p JOIN jobs j ON j.id=p.id WHERE p.id=?1 AND p.token=?2 AND j.state IN ('planning','scanning'))",params![id,token],|r|r.get::<_,bool>(0))?,"manifest is no longer being planned");
        let mut count = 0;
        {
            let mut key =
                tx.prepare("INSERT INTO manifest_keys(job_id,side,key) VALUES(?1,?2,?3)")?;
            let mut contains = tx.prepare(
                "SELECT EXISTS(SELECT 1 FROM manifest_keys WHERE job_id=?1 AND side=0 AND key=?2)",
            )?;
            let mut insert =
                tx.prepare("INSERT INTO tasks(job_id,body,action) VALUES(?1,?2,?3)")?;
            for object in objects {
                key.execute(params![id, if source { 0 } else { 1 }, object.key])
                    .context("duplicate object in manifest scan")?;
                let missing = !source
                    && !contains.query_row(params![id, object.key], |r| r.get::<_, bool>(0))?;
                let check_extra =
                    missing && header.source_key.is_none() && header.mode == Mode::Check;
                if check_extra && header.transfer.check.is_none() {
                    anyhow::bail!("extra destination object: {}", object.key);
                }
                let check_extra =
                    check_extra && header.transfer.check.as_ref().is_some_and(|s| !s.one_way);
                let delete = missing && header.source_key.is_none() && header.mode == Mode::Sync;
                if source || delete || check_extra {
                    let mut task = header.object_task(object, delete);
                    if check_extra {
                        task.action = Action::CheckExtra;
                    }
                    let action = match task.action {
                        Action::Copy => "copy",
                        Action::Check => "check",
                        Action::CheckExtra => "check_extra",
                        Action::SumCheck => "sum_check",
                        Action::SumMissing => "sum_missing",
                        Action::Delete => "delete",
                        Action::MoveCopy => "move_copy",
                        Action::RemoveSource => unreachable!(),
                    };
                    insert.execute(params![id, serde_json::to_string(&task)?, action])?;
                    count += 1;
                }
            }
        }
        tx.commit()?;
        Ok(count)
    }
    fn abort_planning(&self, id: &str, token: &str) -> Result<()> {
        self.fail_scan(id, token, "scan interrupted or did not finish")
    }
    fn fail_scan(&self, id: &str, token: &str, error: &str) -> Result<()> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let owns: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM planning_jobs WHERE id=?1 AND token=?2)",
            params![id, token],
            |r| r.get(0),
        )?;
        if owns {
            tx.execute(
                "UPDATE scan_inputs SET state='failed' WHERE job_id=?1 AND state='reading'",
                [id],
            )?;
            let streaming: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM streaming_jobs WHERE job_id=?1)",
                [id],
                |r| r.get(0),
            )?;
            if streaming {
                tx.execute(
                    "INSERT OR REPLACE INTO scan_errors VALUES(?1,?2)",
                    params![id, error.chars().take(2048).collect::<String>()],
                )?;
                tx.execute(
                    "UPDATE jobs SET state='failed' WHERE id=?1 AND state!='cancelled'",
                    [id],
                )?;
            }
            tx.execute("DELETE FROM sum_entries WHERE job_id=?1", [id])?;
            tx.execute(
                "UPDATE jobs SET state='cancelled' WHERE id=?1 AND state='planning'",
                [id],
            )?;
            tx.execute("UPDATE tasks SET state='cancelled',error='manifest scan did not finish' WHERE job_id=?1 AND state='pending'",[id])?;
            tx.execute("DELETE FROM planning_jobs WHERE id=?1", [id])?;
        }
        tx.commit()?;
        Ok(())
    }
    /// Call once when the single coordinator starts, before accepting requests.
    pub fn recover_planning(&self) -> Result<usize> {
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute("INSERT OR REPLACE INTO scan_errors SELECT p.id,'master stopped during streaming scan; resubmit to rescan' FROM planning_jobs p JOIN streaming_jobs s ON s.job_id=p.id",[])?;
        tx.execute("UPDATE tasks SET state='cancelled',token=NULL,deadline=NULL,error='master stopped during streaming scan' WHERE state='pending' AND job_id IN (SELECT id FROM planning_jobs WHERE id IN (SELECT job_id FROM streaming_jobs))",[])?;
        tx.execute("UPDATE jobs SET state='failed' WHERE id IN (SELECT id FROM planning_jobs WHERE id IN (SELECT job_id FROM streaming_jobs)) AND state!='cancelled'",[])?;
        tx.execute("UPDATE tasks SET state='cancelled',error='coordinator stopped during manifest scan' WHERE state='pending' AND job_id IN (SELECT id FROM jobs WHERE state='planning')",[])?;
        let count = tx.execute(
            "UPDATE jobs SET state='cancelled' WHERE state='planning'",
            [],
        )?;
        tx.execute(
            "DELETE FROM planning_jobs WHERE id IN (SELECT id FROM jobs WHERE state IN ('cancelled','failed'))",
            [],
        )?;
        tx.execute(
            "DELETE FROM sum_entries WHERE job_id IN (SELECT id FROM jobs WHERE state='cancelled')",
            [],
        )?;
        tx.commit()?;
        Ok(count)
    }
}
impl Planning {
    async fn sum_transaction<F, T>(&self, operation: F) -> Result<T>
    where
        F: FnOnce(&rusqlite::Transaction<'_>, &Plan, &str) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let queue = self.queue.clone();
        let header = self.header.clone();
        let id = self.id.clone();
        let token = self.token.clone();
        tokio::task::spawn_blocking(move||{
            let mut conn=queue.conn.lock().map_err(|_|anyhow::anyhow!("queue poisoned"))?;
            let tx=conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            ensure!(tx.query_row("SELECT EXISTS(SELECT 1 FROM planning_jobs p JOIN jobs j ON j.id=p.id WHERE p.id=?1 AND p.token=?2 AND j.state IN ('planning','scanning'))",params![id,token],|r|r.get::<_,bool>(0))?,"SUM manifest is no longer being planned");
            let result=operation(&tx,&header,&id)?;tx.commit()?;Ok(result)
        }).await?
    }
    pub(crate) async fn sum_rows(&self, rows: Vec<(String, String)>) -> Result<()> {
        self.sum_transaction(move |tx, _, id| {
            let mut insert = tx
                .prepare("INSERT OR IGNORE INTO sum_entries(job_id,key,digest) VALUES(?1,?2,?3)")?;
            for (key, digest) in rows {
                insert.execute(params![id, key, digest])?;
            }
            Ok(())
        })
        .await
    }
    pub(crate) async fn sum_targets(&mut self, objects: Vec<Snapshot>) -> Result<()> {
        let (count,bytes)=self.sum_transaction(move|tx,header,id|{
            let mut count=0usize;let mut bytes=0u64;
            for object in objects {
                let normalized=crate::checksum::normal(&object.key);
                let row:Option<(String,bool)>=tx.query_row("SELECT digest,consumed FROM sum_entries WHERE job_id=?1 AND key=?2",params![id,normalized],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                tx.execute("INSERT INTO sum_entries(job_id,key,digest,consumed) VALUES(?1,?2,'',1) ON CONFLICT(job_id,key) DO UPDATE SET consumed=1",params![id,normalized])?;
                if row.is_none() && header.transfer.check.as_ref().is_some_and(|s|s.one_way){continue}
                bytes=bytes.checked_add(object.size).context("SUM byte count overflow")?;
                let mut task=header.object_task(object,false);
                task.action=if row.is_some(){Action::SumCheck}else{Action::CheckExtra};
                task.expected_sum=row.map(|(digest,consumed)|if consumed {String::new()}else{digest});
                tx.execute("INSERT INTO tasks(job_id,body,action) VALUES(?1,?2,?3)",params![id,serde_json::to_string(&task)?,if task.action==Action::SumCheck{"sum_check"}else{"check_extra"}])?;
                count+=1;
            }
            Ok((count,bytes))
        }).await?;
        self.sources = self
            .sources
            .checked_add(count)
            .context("SUM task count overflow")?;
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .context("SUM byte count overflow")?;
        Ok(())
    }
    pub(crate) async fn sum_missing(&mut self, filter: crate::filter::Filter) -> Result<()> {
        loop {
            let filter = filter.clone();
            let (visited,count)=self.sum_transaction(move|tx,header,id|{
                let rows=tx.prepare("SELECT key,digest FROM sum_entries WHERE job_id=?1 AND consumed=0 ORDER BY key LIMIT 128")?.query_map([id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<std::result::Result<Vec<_>,_>>()?;
                let visited=rows.len();let mut count=0usize;
                for (key,digest) in rows {
                    tx.execute("DELETE FROM sum_entries WHERE job_id=?1 AND key=?2",params![id,key])?;
                    if !filter.remote(&key){continue}
                    let mut task=header.object_task(Snapshot{key,size:0,modified:"1970-01-01T00:00:00Z".into(),etag:None,version:None},false);
                    task.action=Action::SumMissing;task.expected_sum=Some(digest);
                    tx.execute("INSERT INTO tasks(job_id,body,action) VALUES(?1,?2,'sum_missing')",params![id,serde_json::to_string(&task)?])?;count+=1;
                }
                Ok((visited,count))
            }).await?;
            self.sources = self
                .sources
                .checked_add(count)
                .context("SUM task count overflow")?;
            if visited < 128 {
                break;
            }
        }
        loop {
            let removed=self.sum_transaction(|tx,_,id|Ok(tx.execute("DELETE FROM sum_entries WHERE job_id=?1 AND key IN (SELECT key FROM sum_entries WHERE job_id=?1 LIMIT 128)",[id])?)).await?;
            if removed < 128 {
                break;
            }
        }
        Ok(())
    }
    pub(crate) async fn append(&mut self, source: bool, objects: Vec<Snapshot>) -> Result<()> {
        let bytes = if source {
            objects.iter().try_fold(0u64, |sum, item| {
                sum.checked_add(item.size)
                    .context("manifest byte count overflow")
            })?
        } else {
            0
        };
        let queue = self.queue.clone();
        let id = self.id.clone();
        let token = self.token.clone();
        let header = self.header.clone();
        let count = tokio::task::spawn_blocking(move || {
            queue.append_manifest(&id, &token, &header, source, objects)
        })
        .await??;
        if source {
            self.sources = self
                .sources
                .checked_add(count)
                .context("manifest task count overflow")?;
            self.bytes = self
                .bytes
                .checked_add(bytes)
                .context("manifest byte count overflow")?;
        } else {
            self.deletes = self
                .deletes
                .checked_add(count)
                .context("manifest task count overflow")?;
        }
        Ok(())
    }
    pub(crate) async fn finish(mut self) -> Result<crate::manifest::Submitted> {
        self.header.bytes = self.bytes;
        let tasks = self
            .sources
            .checked_mul(if self.header.mode.is_move() { 2 } else { 1 })
            .and_then(|n| n.checked_add(self.deletes))
            .context("manifest task count overflow")?;
        let queue = self.queue.clone();
        let id = self.id.clone();
        let token = self.token.clone();
        let header = self.header.clone();
        tokio::task::spawn_blocking(move ||->Result<()> {
            let mut conn=queue.conn.lock().map_err(|_|anyhow::anyhow!("queue poisoned"))?;
            let tx=conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let changed=tx.execute("UPDATE jobs SET plan=?1,state=?2 WHERE id=?3 AND state IN ('planning','scanning') AND EXISTS(SELECT 1 FROM planning_jobs p WHERE p.id=jobs.id AND p.token=?4)",params![serde_json::to_string(&header)?,if tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE job_id=?1 AND state='failed')",[&id],|r|r.get::<_,bool>(0))? {"failed"} else if !tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE job_id=?1 AND state!='done')",[&id],|r|r.get::<_,bool>(0))? {"succeeded"} else {"running"},id,token])?;
            ensure!(changed==1,"manifest is no longer being planned");
            tx.execute("DELETE FROM sum_entries WHERE job_id=?1",[&id])?;
            tx.execute("DELETE FROM planning_jobs WHERE id=?1",[id])?;tx.commit()?;Ok(())
        }).await??;
        self.closed = true;
        Ok(crate::manifest::Submitted {
            scanning: false,
            job_id: self.id.clone(),
            tasks,
            bytes: self.bytes,
        })
    }
    pub(crate) fn submitted(&self) -> crate::manifest::Submitted {
        crate::manifest::Submitted {
            scanning: true,
            job_id: self.id.clone(),
            tasks: 0,
            bytes: 0,
        }
    }
    pub(crate) async fn abort_error(&mut self, error: &str) -> Result<()> {
        let queue = self.queue.clone();
        let id = self.id.clone();
        let token = self.token.clone();
        let error = error.to_owned();
        tokio::task::spawn_blocking(move || queue.fail_scan(&id, &token, &error)).await??;
        self.closed = true;
        Ok(())
    }
    pub(crate) async fn abort(&mut self) -> Result<()> {
        let queue = self.queue.clone();
        let id = self.id.clone();
        let token = self.token.clone();
        tokio::task::spawn_blocking(move || queue.abort_planning(&id, &token)).await??;
        self.closed = true;
        Ok(())
    }
}
impl Drop for Planning {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        let queue = self.queue.clone();
        let id = self.id.clone();
        let token = self.token.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(move || {
                let _ = queue.abort_planning(&id, &token);
            });
        } else {
            let _ = queue.abort_planning(&id, &token);
        }
    }
}
#[cfg(test)]
impl Planning {
    pub(crate) fn id_for_test(&self) -> &str {
        &self.id
    }
    pub(crate) fn disarm_for_test(&mut self) {
        self.closed = true;
    }
}

impl Queue {
    pub(crate) fn set_live_limits(&self, settings: &crate::live::Settings) -> Result<()> {
        settings.validate()?;
        let mut conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute("DELETE FROM job_limits", [])?;
        if let Some(limit) = settings.job_transfers {
            tx.execute("INSERT INTO job_limits VALUES('*',?1)", [limit as i64])?;
        }
        for (job, limit) in &settings.jobs {
            if let Some(limit) = limit.transfers {
                tx.execute(
                    "INSERT INTO job_limits VALUES(?1,?2)",
                    params![job, limit as i64],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }
    pub(crate) fn release(&self, id: i64, token: &str, now: i64) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        Ok(conn.execute("UPDATE tasks SET state='pending',attempts=MAX(attempts-1,0),token=NULL,deadline=NULL,ready=0 WHERE id=?1 AND token=?2 AND state='running' AND deadline>?3",params![id,token,now])?==1)
    }
}

impl Queue {
    pub(crate) fn input(
        &self,
        job: &str,
        path: &str,
        state: &str,
        metadata: Option<&str>,
        rows: u64,
    ) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        conn.execute("INSERT INTO scan_inputs(job_id,path,state,metadata,rows) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(job_id,path) DO UPDATE SET state=excluded.state,metadata=COALESCE(excluded.metadata,scan_inputs.metadata),rows=excluded.rows",params![job,path,state,metadata,rows as i64])?;
        Ok(())
    }
    pub(crate) fn referenced(&self, job: &str, path: &str, insert: bool) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        if insert {
            conn.execute(
                "INSERT OR IGNORE INTO scan_refs VALUES(?1,?2)",
                params![job, path],
            )?;
        }
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM scan_refs WHERE job_id=?1 AND path=?2)",
            params![job, path],
            |r| r.get(0),
        )?)
    }
    pub(crate) fn deferred_input(&self, job: &str) -> Result<Option<(String, String)>> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        Ok(conn.query_row("SELECT path,metadata FROM scan_inputs WHERE job_id=?1 AND state='deferred' ORDER BY path LIMIT 1",[job],|r|Ok((r.get(0)?,r.get(1)?))).optional()?)
    }
    pub(crate) fn source_seen(&self, job: &str, key: &str) -> Result<bool> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM manifest_keys WHERE job_id=?1 AND side=0 AND key=?2)",
            params![job, key],
            |r| r.get(0),
        )?)
    }
    pub(crate) fn inputs_page(&self, job: &str, after: &str) -> Result<serde_json::Value> {
        let conn = self
            .conn
            .lock()
            .map_err(|_| anyhow::anyhow!("queue poisoned"))?;
        let mut stmt=conn.prepare("SELECT path,state,metadata,rows FROM scan_inputs WHERE job_id=?1 AND path>?2 ORDER BY path LIMIT 129")?;
        let mut rows = stmt
            .query_map(params![job, after], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let more = rows.len() > 128;
        rows.truncate(128);
        let next = if more {
            rows.last().map(|r| r.0.clone())
        } else {
            None
        };
        let items=rows.into_iter().map(|(path,state,metadata,rows)|serde_json::json!({"id":path,"state":state,"metadata":metadata.and_then(|m|serde_json::from_str::<serde_json::Value>(&m).ok()),"rows":rows})).collect::<Vec<_>>();
        Ok(serde_json::json!({"inputs":items,"next":next}))
    }
}
impl Planning {
    pub(crate) fn source_count(&self) -> usize {
        self.sources
    }
    pub(crate) fn queue(&self) -> std::sync::Arc<Queue> {
        self.queue.clone()
    }
    pub(crate) fn job_id(&self) -> &str {
        &self.id
    }
    pub(crate) async fn append_unique(&mut self, objects: Vec<Snapshot>) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        let mut batch = Vec::new();
        for object in objects {
            if seen.insert(object.key.clone()) && !self.queue.source_seen(&self.id, &object.key)? {
                batch.push(object);
            }
        }
        if !batch.is_empty() {
            self.append(true, batch).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod coordinator_tests {
    use super::*;
    #[test]
    fn exclusive_coordinator_lock_releases_on_drop_and_canonicalizes_aliases() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("queue.db");
        let a = Queue::open(&path, 1000, 2)?;
        let guard = a.coordinator_lock()?;
        let b = Queue::open(&temp.path().join("./queue.db"), 1000, 2)?;
        assert!(b.coordinator_lock().is_err());
        drop(guard);
        assert!(b.coordinator_lock().is_ok());
        Ok(())
    }
}
