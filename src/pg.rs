//! PostgreSQL owns the job, source membership, leases and receipts. A session
//! advisory lock ties ownership to the same connection as all queue writes.
use crate::{
    model::*,
    queue::{ManifestSide, Queue, WorkerFeatures},
    storage::Config,
};
use anyhow::{Context, Result, ensure};
use std::future::Future;
use tokio::sync::RwLock;
use tokio_postgres::{Client, NoTls, Transaction};
use uuid::Uuid;

pub(crate) struct Postgres {
    db: RwLock<Client>,
    ttl: i64,
    attempts: i64,
}

// Queue is synchronous today. Yield the runtime thread while awaiting the
// Postgres driver. The CLI master runs on the multi-threaded Tokio runtime.
fn wait<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(future))
}
impl Postgres {
    pub async fn open(dsn: &str, ttl: i64, attempts: u32) -> Result<Self> {
        ensure!(
            tokio::runtime::Handle::current().runtime_flavor()
                == tokio::runtime::RuntimeFlavor::MultiThread,
            "PostgreSQL requires a multithreaded runtime"
        );
        let (client, connection) = tokio_postgres::connect(dsn, NoTls)
            .await
            .context("open PostgreSQL queue")?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                eprintln!("PostgreSQL session lost, restart coordinator: {e}");
            }
        });
        ensure!(
            client
                .query_one("SELECT pg_try_advisory_lock(88239761352630)", &[])
                .await?
                .get::<_, bool>(0),
            "another coordinator owns this PostgreSQL queue"
        );
        client.batch_execute(include_str!("pg_schema.sql")).await?;
        Ok(Self {
            db: RwLock::new(client),
            ttl,
            attempts: attempts.into(),
        })
    }
    pub fn begin(
        &self,
        id: &str,
        token: &str,
        config: &Config,
        plan: &Plan,
        resume: Option<&str>,
    ) -> Result<()> {
        ensure!(plan.mode != Mode::Check, "use SQLite for check/SUM jobs");
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            for row in tx
                .query(
                    "SELECT plan FROM rc_jobs WHERE state NOT IN ('cancelled','succeeded')",
                    &[],
                )
                .await?
            {
                Queue::check_overlap(config, plan, &serde_json::from_str(row.get(0))?)?;
            }
            let state = if config.streaming {
                "scanning"
            } else {
                "planning"
            };
            tx.execute(
                "INSERT INTO rc_jobs(id,plan,state,scan_token,started,resume) VALUES($1,$2,$3,$4,$5,$6)",
                &[
                    &id,
                    &serde_json::to_string(plan)?,
                    &state,
                    &token,
                    &crate::queue::now_ms(),
                    &resume,
                ],
            )
            .await?;
            tx.commit().await?;
            Ok(())
        })
    }
    pub fn append(
        &self,
        id: &str,
        token: &str,
        plan: &Plan,
        side: ManifestSide,
        objects: Vec<Snapshot>,
        rename: bool,
    ) -> Result<(usize, u64)> {
        let source = side != ManifestSide::Destination;
        let local = plan.destination.remote.is_none() && plan.source_key.is_none();
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            ensure!(tx.query_opt("SELECT 1 FROM rc_jobs WHERE id=$1 AND scan_token=$2 AND state IN ('scanning','planning') FOR UPDATE",&[&id,&token]).await?.is_some(),"scan not active");
            let keys: Vec<_> = objects.iter().map(|o| o.key.clone()).collect();
            if !source {
                tx.execute(
                    "INSERT INTO rc_dest_keys(job,key) SELECT $1,unnest($2::text[])",
                    &[&id, &keys],
                )
                .await
                .context("record unique destination keys")?;
            }
            let folded: Vec<_> = keys
                .iter()
                .map(|k| {
                    if local {
                        crate::local_names::folded(k)
                    } else {
                        k.clone()
                    }
                })
                .collect();
            let mut names = std::collections::HashMap::<String, Vec<String>>::new();
            for row in tx
                .query(
                    "SELECT folded,key FROM rc_keys WHERE job=$1 AND folded=ANY($2)",
                    &[&id, &folded],
                )
                .await?
            {
                names.entry(row.get(0)).or_default().push(row.get(1));
            }
            let (mut bodies, mut actions, mut new_keys, mut new_names) =
                (vec![], vec![], vec![], vec![]);
            let mut bytes = 0u64;
            for (o, fold) in objects.into_iter().zip(folded) {
                let existing = names.entry(fold.clone()).or_default();
                let mut found = false;
                for k in existing.iter() {
                    if k == &o.key {
                        ensure!(
                            !source || side == ManifestSide::UniqueSource,
                            "duplicate object in manifest scan"
                        );
                        found = true;
                        break;
                    }
                    if local
                        && crate::local_names::equivalent(
                            std::path::Path::new(&plan.destination.root),
                            k,
                            &o.key,
                        )?
                    {
                        ensure!(!source, "source names identify the same destination file");
                        found = true;
                        break;
                    }
                }
                if found {
                    continue;
                }
                if source {
                    bytes = bytes.checked_add(o.size).context("source bytes overflow")?;
                    existing.push(o.key.clone());
                    new_keys.push(o.key.clone());
                    new_names.push(fold);
                } else if plan.mode != Mode::Sync || plan.source_key.is_some() {
                    continue;
                }
                let mut task = plan.object_task(o, !source);
                if rename {
                    task.action = Action::RenameLocal;
                }
                actions.push(
                    serde_json::to_value(task.action)?
                        .as_str()
                        .unwrap()
                        .to_string(),
                );
                bodies.push(serde_json::to_string(&task)?);
            }
            tx.execute("INSERT INTO rc_keys(job,key,folded) SELECT $1,* FROM unnest($2::text[],$3::text[])",&[&id,&new_keys,&new_names]).await?;
            tx.execute("INSERT INTO rc_tasks(job,body,action) SELECT $1,* FROM unnest($2::text[],$3::text[])",&[&id,&bodies,&actions]).await?;
            tx.commit().await?;
            Ok((bodies.len(), bytes))
        })
    }
    async fn refresh(tx: &Transaction<'_>, job: &str) -> Result<()> {
        tx.execute("UPDATE rc_jobs SET state=CASE
        WHEN EXISTS(SELECT FROM rc_tasks WHERE job=$1 AND state='failed') THEN 'failed'
        WHEN scan_token IS NOT NULL THEN state
        WHEN EXISTS(SELECT FROM rc_tasks WHERE job=$1 AND state!='done') THEN 'running' ELSE 'succeeded' END
        WHERE id=$1 AND state IN ('running','planning','scanning')",&[&job]).await?;
        Ok(())
    }
    pub fn finish_scan(&self, id: &str, token: &str, plan: &Plan) -> Result<()> {
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            ensure!(tx.execute("UPDATE rc_jobs SET plan=$3,scan_token=NULL,resume=NULL WHERE id=$1 AND scan_token=$2 AND state IN ('scanning','planning')",&[&id,&token,&serde_json::to_string(plan)?]).await?==1,"scan no longer active");
            Self::refresh(&tx, id).await?;
            tx.commit().await?;
            Ok(())
        })
    }
    pub fn fail_scan(&self, id: &str, token: &str, error: &str) -> Result<()> {
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            if tx.execute("UPDATE rc_jobs SET state='failed',scan_error=left($3,2048),scan_token=NULL,resume=NULL WHERE id=$1 AND scan_token=$2",&[&id,&token,&error]).await?!=0 {
            tx.execute("UPDATE rc_tasks SET state='cancelled' WHERE job=$1 AND state='pending'",&[&id]).await?;
            tx.execute("UPDATE rc_inputs SET state='failed' WHERE job=$1 AND state='reading'",&[&id]).await?;
        }
            tx.commit().await?;
            Ok(())
        })
    }
    pub fn recover(&self, config: &Config) -> Result<()> {
        wait(async {
            let db = self.db.read().await;
            ensure!(
                config.resume_scans
                    || db
                        .query_opt(
                            "SELECT 1 FROM rc_jobs WHERE resume IS NOT NULL LIMIT 1",
                            &[]
                        )
                        .await?
                        .is_none(),
                "restart master with --resume-scans"
            );
            db.execute("DELETE FROM rc_progress WHERE job IN (SELECT id FROM rc_jobs WHERE resume IS NULL)",&[]).await?;
            db.execute("UPDATE rc_progress SET seen=false", &[]).await?;
            Ok(())
        })?;
        let interrupted = wait(async {
            Ok(self.db.read().await.query("SELECT id,scan_token FROM rc_jobs WHERE scan_token IS NOT NULL AND (resume IS NULL OR NOT $1 OR state!='scanning')",&[&config.resume_scans]).await?)
        })?;
        for row in interrupted {
            self.fail_scan(
                row.get(0),
                row.get(1),
                "interrupted scan, cancel and resubmit",
            )?;
        }
        Ok(())
    }
    pub fn claim(&self, now: i64, f: WorkerFeatures) -> Result<Vec<Lease>> {
        ensure!(
            f.resume
                && f.moves
                && f.transfer
                && f.file_jobs
                && f.default_comparison
                && f.crypt
                && f.local_rename
                && f.obs
                && f.extended_hashes,
            "upgrade worker to use PostgreSQL"
        );
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            let expired=tx.query("UPDATE rc_tasks SET state=CASE WHEN publishing OR attempts >= $1 THEN 'failed' ELSE 'pending' END,
         error=CASE WHEN publishing THEN 'publication uncertain, drain workers and cancel' ELSE 'worker lease expired' END,token=NULL,deadline=NULL
         WHERE state='running' AND deadline<=$2 RETURNING job",&[&self.attempts,&now]).await?;
            for row in expired {
                Self::refresh(&tx, row.get(0)).await?;
            }
            let token = Uuid::new_v4().to_string();
            let row=tx.query_opt("WITH next AS (
          SELECT candidate.id FROM rc_jobs j JOIN rc_metrics m ON m.job=j.id
          LEFT JOIN rc_limits l ON l.job=j.id
          CROSS JOIN LATERAL (
            SELECT t.id FROM rc_tasks t
            WHERE t.job=j.id AND t.state='pending' AND t.ready<=$1
              AND m.running < COALESCE(l.cap,(SELECT cap FROM rc_limits WHERE job='*'),2147483647)
              AND (t.action NOT IN ('delete','remove_source','rename_local') OR
                (j.scan_token IS NULL AND NOT EXISTS (SELECT FROM rc_tasks u WHERE u.job=j.id AND u.state!='done' AND u.action NOT IN ('delete','remove_source','rename_local'))))
            ORDER BY t.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED
          ) candidate
          WHERE j.state IN ('running','scanning')
          ORDER BY candidate.id LIMIT 1 FOR UPDATE OF j SKIP LOCKED)
          UPDATE rc_tasks t SET token=$2,deadline=$3,attempts=attempts+1,state='running' FROM next WHERE t.id=next.id
          RETURNING t.id,t.job,t.body,t.attempts,t.receipt,t.compared",&[&now,&token,&(now+self.ttl)]).await?;
            let mut leases = Vec::new();
            if let Some(r) = row {
                leases.push(Lease {
                    task_id: r.get(0),
                    job_id: r.get(1),
                    task: serde_json::from_str(r.get(2))?,
                    token,
                    attempt: u32::try_from(r.get::<_, i64>(3))?,
                    receipt: r
                        .get::<_, Option<&str>>(4)
                        .map(serde_json::from_str)
                        .transpose()?,
                    comparison_receipt: r
                        .get::<_, Option<&str>>(5)
                        .map(serde_json::from_str)
                        .transpose()?,
                });
            }
            tx.commit().await?;
            Ok(leases)
        })
    }
    pub fn renew(&self, id: i64, token: &str, now: i64, publish: bool) -> Result<bool> {
        wait(async {
            let db = self.db.read().await;
            let now = now.max(crate::queue::now_ms());
            Ok(db.execute("UPDATE rc_tasks SET deadline=$4,publishing=publishing OR $5
      WHERE id=$1 AND token=$2 AND deadline>$3 AND state='running' AND job IN (SELECT id FROM rc_jobs WHERE state IN ('running','scanning'))",&[&id,&token,&now,&(now+self.ttl),&publish]).await?==1)
        })
    }
    pub fn release(&self, id: i64, token: &str, now: i64) -> Result<bool> {
        wait(async {
            Ok(self.db.read().await.execute("UPDATE rc_tasks SET state='pending',attempts=attempts-1,token=NULL,deadline=NULL WHERE id=$1 AND token=$2 AND deadline>$3 AND NOT publishing AND state='running'",&[&id,&token,&now]).await?==1)
        })
    }
    pub fn finish(
        &self,
        id: i64,
        token: &str,
        error: Option<&str>,
        out: &crate::comparison::Outcome,
        now: i64,
    ) -> Result<bool> {
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            let Some(r)=tx.query_opt("SELECT job,attempts,body FROM rc_tasks WHERE id=$1 AND token=$2 AND deadline>$3 AND state='running' FOR UPDATE",&[&id,&token,&now]).await? else{return Ok(false)};
            let job: &str = r.get(0);
            let attempts: i64 = r.get(1);
            let mut task: Task = serde_json::from_str(r.get(2))?;
            Queue::validate_outcome(&task, error, out)?;
            if task.action == Action::MoveCopy
                && error.is_none()
                && (out.receipt.is_some() || out.comparison_receipt.is_some())
            {
                task.action = Action::RemoveSource;
                tx.execute("INSERT INTO rc_tasks(job,body,action,receipt,compared) VALUES($1,$2,'remove_source',$3,$4)",&[&job,&serde_json::to_string(&task)?,&out.receipt.as_ref().map(serde_json::to_string).transpose()?,&out.comparison_receipt.as_ref().map(serde_json::to_string).transpose()?]).await?;
            }
            let state = if error.is_none() {
                "done"
            } else if attempts >= self.attempts {
                "failed"
            } else {
                "pending"
            };
            let ready = now + (1i64 << attempts.min(5)) * 1000;
            tx.execute("UPDATE rc_tasks SET state=$2,token=NULL,deadline=NULL,ready=$3,error=left($4,2048),skipped=$5,publishing=false WHERE id=$1",&[&id,&state,&ready,&error,&out.skipped]).await?;
            Self::refresh(&tx, job).await?;
            tx.commit().await?;
            Ok(true)
        })
    }
    pub fn status(&self, id: &str) -> Result<JobStatus> {
        wait(async {
            let db = self.db.read().await;
            let row=db.query_one("SELECT state,scan_error,scan_token IS NOT NULL,COALESCE((SELECT cap FROM rc_limits WHERE job=$1),(SELECT cap FROM rc_limits WHERE job='*')) FROM rc_jobs WHERE id=$1",&[&id]).await?;
            let mut status = JobStatus {
                id: id.to_string(),
                state: row.get(0),
                scan_error: row.get(1),
                scanning: row.get(2),
                concurrency_limit: row.get::<_, Option<i64>>(3).map(|n| n as usize),
                pending: 0,
                done: 0,
                running: 0,
                cancelled: 0,
                failed: 0,
                skipped: 0,
                errors: vec![],
            };
            if let Some(counts) = db.query_opt(
                "SELECT total-done-running-failed-cancelled,done,running,cancelled,failed,skipped FROM rc_metrics WHERE job=$1",
                &[&id],
            ).await? {
                status.pending = counts.get::<_,i64>(0).try_into()?;
                status.done = counts.get::<_,i64>(1).try_into()?;
                status.running = counts.get::<_,i64>(2).try_into()?;
                status.cancelled = counts.get::<_,i64>(3).try_into()?;
                status.failed = counts.get::<_,i64>(4).try_into()?;
                status.skipped = counts.get::<_,i64>(5).try_into()?;
            }
            status.errors=db.query("SELECT error FROM rc_tasks WHERE job=$1 AND error IS NOT NULL ORDER BY id LIMIT 10",&[&id]).await?.into_iter().map(|r|r.get(0)).collect();
            Ok(status)
        })
    }
    pub fn retry(&self, id: &str) -> Result<()> {
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            ensure!(tx.execute("UPDATE rc_jobs SET state='running' WHERE id=$1 AND state='failed' AND scan_token IS NULL AND scan_error IS NULL AND NOT EXISTS(SELECT FROM rc_tasks WHERE job=$1 AND publishing)",&[&id]).await?==1,"retry requires a completed scan, failed job and no uncertain publication");
            tx.execute("UPDATE rc_tasks SET state='pending',attempts=0,error=NULL,ready=0 WHERE job=$1 AND state='failed'",&[&id]).await?;
            tx.commit().await?;
            Ok(())
        })
    }
    pub fn cancel(&self, id: &str) -> Result<()> {
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            ensure!(tx.execute("UPDATE rc_jobs SET state='cancelled',scan_token=NULL,resume=NULL WHERE id=$1 AND state!='succeeded'",&[&id]).await?==1,"unknown or completed job");
            tx.execute("UPDATE rc_tasks SET state='cancelled',token=NULL,deadline=NULL WHERE job=$1 AND state!='done'",&[&id]).await?;
            tx.commit().await?;
            Ok(())
        })
    }
    pub fn limits(&self, s: &crate::live::Settings) -> Result<()> {
        s.validate()?;
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            tx.execute("DELETE FROM rc_limits", &[]).await?;
            for (job, cap) in s
                .jobs
                .iter()
                .map(|(id, l)| (id.as_str(), l.transfers))
                .chain([("*", s.job_transfers)])
            {
                if let Some(n) = cap {
                    tx.execute("INSERT INTO rc_limits VALUES($1,$2)", &[&job, &(n as i64)])
                        .await?;
                }
            }
            tx.commit().await?;
            Ok(())
        })
    }
    pub fn input(
        &self,
        id: &str,
        path: &str,
        state: &str,
        data: Option<&str>,
        rows: u64,
    ) -> Result<()> {
        wait(async {
            self.db.read().await.execute("INSERT INTO rc_inputs VALUES($1,$2,$3,$4,$5) ON CONFLICT(job,path) DO UPDATE SET state=excluded.state,metadata=coalesce(excluded.metadata,rc_inputs.metadata),records=excluded.records",&[&id,&path,&state,&data,&(rows as i64)]).await?;
            Ok(())
        })
    }
    pub fn referenced(&self, id: &str, path: &str, insert: bool) -> Result<bool> {
        wait(async {
            let db = self.db.read().await;
            if insert {
                db.execute(
                    "INSERT INTO rc_refs VALUES($1,$2) ON CONFLICT DO NOTHING",
                    &[&id, &path],
                )
                .await?;
                return Ok(true);
            }
            Ok(db
                .query_opt(
                    "SELECT 1 FROM rc_refs WHERE job=$1 AND path=$2",
                    &[&id, &path],
                )
                .await?
                .is_some())
        })
    }
    pub fn deferred(&self, id: &str) -> Result<Option<(String, String)>> {
        wait(async {
            Ok(self.db.read().await.query_opt("SELECT path,metadata FROM rc_inputs WHERE job=$1 AND state='deferred' ORDER BY path LIMIT 1",&[&id]).await?.map(|r|(r.get(0),r.get(1))))
        })
    }
    pub fn inputs_page(&self, id: &str, after: &str) -> Result<serde_json::Value> {
        wait(async {
            let rows=self.db.read().await.query("SELECT path,state,metadata,records FROM rc_inputs WHERE job=$1 AND path>$2 ORDER BY path LIMIT 129",&[&id,&after]).await?;
            let next = (rows.len() > 128).then(|| rows[127].get::<_, String>(0));
            let inputs:Vec<_>=rows.iter().take(128).map(|r|serde_json::json!({"id":r.get::<_,&str>(0),"state":r.get::<_,&str>(1),"metadata":r.get::<_,Option<&str>>(2).and_then(|s|serde_json::from_str::<serde_json::Value>(s).ok()),"rows":r.get::<_,i64>(3)})).collect();
            Ok(serde_json::json!({"inputs":inputs,"next":next}))
        })
    }
}
impl Postgres {
    pub fn unfinished(&self) -> Result<Vec<crate::queue::SavedScan>> {
        wait(async {
            Ok(self.db.read().await.query("SELECT j.id,j.scan_token,j.plan,j.resume,count(t.id),coalesce(sum((t.body::jsonb->'object'->>'size')::bigint),0)::bigint
            FROM rc_jobs j LEFT JOIN rc_tasks t ON t.job=j.id WHERE j.resume IS NOT NULL AND j.state='scanning' GROUP BY j.id",&[]).await?.into_iter().map(|r|(r.get(0),r.get(1),r.get(2),r.get(3),r.get(4),r.get(5))).collect())
        })
    }
    pub fn progress(&self, id: &str, path: &str, value: Option<&str>) -> Result<Option<String>> {
        wait(async {
            let db = self.db.read().await;
            if let Some(data) = value {
                db.execute("INSERT INTO rc_progress VALUES($1,$2,$3,true) ON CONFLICT(job,path) DO UPDATE SET value=excluded.value,seen=true",&[&id,&path,&data]).await?;
                Ok(None)
            } else {
                Ok(db
                    .query_opt(
                        "SELECT value FROM rc_progress WHERE job=$1 AND path=$2",
                        &[&id, &path],
                    )
                    .await?
                    .map(|r| r.get(0)))
            }
        })
    }
    pub fn missing(&self, id: &str) -> Result<bool> {
        wait(async {
            Ok(self
                .db
                .read()
                .await
                .query_opt(
                    "SELECT 1 FROM rc_progress WHERE job=$1 AND NOT seen LIMIT 1",
                    &[&id],
                )
                .await?
                .is_some())
        })
    }
}

impl Postgres {
    pub fn metrics(&self) -> Result<Vec<crate::metrics::Sample>> {
        wait(async {
            Ok(self.db.read().await.query("SELECT j.id,j.state,j.started,m.updated,m.total,m.running,m.done,m.failed,m.bytes,m.skipped,m.scanned FROM rc_jobs j LEFT JOIN rc_metrics m ON m.job=j.id ORDER BY j.id",&[]).await?.into_iter().map(|r|{
      let value=|i:usize|r.get::<_,Option<i64>>(i).unwrap_or_default();
      crate::metrics::Sample{job:r.get(0),state:r.get(1),started:r.get(2),updated:value(3),total:value(4),running:value(5),done:value(6),failed:value(7),bytes:value(8),skipped:value(9),scanned:value(10)}
    }).collect())
        })
    }
}

impl Postgres {
    pub fn upload(
        &self,
        request: &crate::upload::Request,
        now: i64,
    ) -> Result<Option<crate::upload::Checkpoint>> {
        use crate::upload::{self, Checkpoint, Command};
        let id = request.task_id;
        wait(async {
            let mut db = self.db.write().await;
            let tx = db.transaction().await?;
            let row=tx.query_opt("SELECT body FROM rc_tasks WHERE id=$1 AND token=$2 AND deadline>$3 AND state='running' FOR UPDATE",
                &[&id,&request.token,&now]).await?.context("multipart task lease lost")?;
            let task: Task = serde_json::from_str(row.get(0))?;
            ensure!(
                matches!(task.action, Action::Copy | Action::MoveCopy)
                    && task.object.size >= 2 * upload::MIN_PART,
                "multipart checkpoint requires a large copy task"
            );
            let part_size = upload::part_size(task.object.size)?;
            let saved = tx
                .query_opt(
                    "SELECT upload_id,part_size FROM rc_uploads WHERE task_id=$1",
                    &[&id],
                )
                .await?;
            let mut current = None;
            if let Some(row) = saved {
                ensure!(
                    row.get::<_, i64>(1) == i64::try_from(part_size)?,
                    "invalid saved part size"
                );
                current = Some(row.get::<_, String>(0));
            }
            if current.is_none()
                && let Command::Begin {
                    upload_id,
                    part_size: requested,
                } = &request.command
            {
                upload::validate_id(upload_id)?;
                ensure!(part_size == *requested, "invalid upload part size");
                tx.execute(
                    "INSERT INTO rc_uploads VALUES($1,$2,$3)",
                    &[&id, &upload_id, &i64::try_from(part_size)?],
                )
                .await?;
                current = Some(upload_id.clone());
            }
            let mut result = None;
            match &request.command {
                Command::Load | Command::Begin { .. } => {
                    if let Some(upload_id) = current {
                        let mut parts = std::collections::BTreeMap::new();
                        for row in tx
                            .query(
                                "SELECT part,body FROM rc_parts WHERE task_id=$1 ORDER BY part",
                                &[&id],
                            )
                            .await?
                        {
                            parts.insert(
                                u32::try_from(row.get::<_, i32>(0))?,
                                serde_json::from_str(row.get(1))?,
                            );
                        }
                        result = Some(Checkpoint {
                            upload_id,
                            part_size,
                            parts,
                        });
                    }
                }
                Command::Part {
                    upload_id,
                    index,
                    part,
                } => {
                    ensure!(
                        current.as_ref() == Some(upload_id),
                        "multipart upload identifier changed"
                    );
                    upload::validate_part(task.object.size, part_size, *index, part)?;
                    let n=tx.execute("INSERT INTO rc_parts VALUES($1,$2,$3)
                       ON CONFLICT(task_id,part) DO UPDATE SET body=excluded.body WHERE rc_parts.body=excluded.body",
                       &[&id,&i32::try_from(*index)?,&serde_json::to_string(part)?]).await?;
                    ensure!(n == 1, "acknowledged multipart part is immutable");
                }
                Command::Reset { upload_id } => {
                    ensure!(
                        current.as_ref().is_none_or(|old| old == upload_id),
                        "multipart upload identifier changed"
                    );
                    tx.execute("DELETE FROM rc_uploads WHERE task_id=$1", &[&id])
                        .await?;
                }
            }
            tx.commit().await?;
            Ok(result)
        })
    }
}
