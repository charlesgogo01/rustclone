BEGIN;
CREATE TABLE IF NOT EXISTS rc_jobs(
 id text PRIMARY KEY,plan text NOT NULL,state text NOT NULL,
 scan_token text,scan_error text,resume text,started bigint NOT NULL);
CREATE TABLE IF NOT EXISTS rc_limits(job text PRIMARY KEY,cap bigint NOT NULL);
CREATE TABLE IF NOT EXISTS rc_tasks(
 id bigserial PRIMARY KEY, job text NOT NULL REFERENCES rc_jobs(id),body text NOT NULL,
 action text NOT NULL,state text NOT NULL DEFAULT 'pending',ready bigint NOT NULL DEFAULT 0,
 attempts bigint NOT NULL DEFAULT 0,token text,deadline bigint,error text,
 publishing boolean NOT NULL DEFAULT false,skipped boolean NOT NULL DEFAULT false,
 receipt text,compared text);
CREATE INDEX IF NOT EXISTS rc_claim ON rc_tasks(id) WHERE state='pending';
CREATE INDEX IF NOT EXISTS rc_job_claim ON rc_tasks(job,id) WHERE state='pending';
CREATE INDEX IF NOT EXISTS rc_errors ON rc_tasks(job,id) WHERE error IS NOT NULL;
CREATE INDEX IF NOT EXISTS rc_active ON rc_tasks(job,state) WHERE state!='done';
CREATE INDEX IF NOT EXISTS rc_expire ON rc_tasks(deadline) WHERE state='running';
CREATE INDEX IF NOT EXISTS rc_barrier ON rc_tasks(job) WHERE state!='done' AND action NOT IN ('delete','remove_source','rename_local');
CREATE TABLE IF NOT EXISTS rc_dest_keys(job text REFERENCES rc_jobs(id),key text,PRIMARY KEY(job,key));
CREATE TABLE IF NOT EXISTS rc_keys(job text REFERENCES rc_jobs(id),key text,folded text NOT NULL,PRIMARY KEY(job,key));
CREATE INDEX IF NOT EXISTS rc_names ON rc_keys(job,folded);
CREATE TABLE IF NOT EXISTS rc_inputs(job text REFERENCES rc_jobs(id),path text,state text,metadata text,records bigint NOT NULL,PRIMARY KEY(job,path));
CREATE TABLE IF NOT EXISTS rc_refs(job text REFERENCES rc_jobs(id),path text,PRIMARY KEY(job,path));
COMMIT;
CREATE TABLE IF NOT EXISTS rc_progress(job text REFERENCES rc_jobs(id),path text,value text NOT NULL,seen boolean NOT NULL,PRIMARY KEY(job,path));
BEGIN;
CREATE TABLE IF NOT EXISTS rc_metrics(job text PRIMARY KEY,updated bigint NOT NULL,total bigint DEFAULT 0,
 running bigint DEFAULT 0,done bigint DEFAULT 0,failed bigint DEFAULT 0,bytes bigint DEFAULT 0,skipped bigint DEFAULT 0,scanned bigint DEFAULT 0);
ALTER TABLE rc_metrics ADD COLUMN IF NOT EXISTS cancelled bigint NOT NULL DEFAULT 0;
CREATE OR REPLACE FUNCTION rc_count_tasks() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='INSERT' THEN
    INSERT INTO rc_metrics(job,updated,total,scanned)
    SELECT job,(extract(epoch from now())*1000)::bigint,count(*),count(*) FILTER (WHERE action IN ('copy','move_copy','rename_local'))
    FROM new_rows GROUP BY job
    ON CONFLICT(job) DO UPDATE SET total=rc_metrics.total+excluded.total,scanned=rc_metrics.scanned+excluded.scanned;
 ELSE
    UPDATE rc_metrics SET updated=(extract(epoch from now())*1000)::bigint,
      cancelled=cancelled+(NEW.state='cancelled')::int-(OLD.state='cancelled')::int,
      running=running+(NEW.state='running')::int-(OLD.state='running')::int,
      done=done+(NEW.state='done')::int-(OLD.state='done')::int,
      failed=failed+(NEW.state='failed')::int-(OLD.state='failed')::int,
      skipped=skipped+NEW.skipped::int-OLD.skipped::int,
      bytes=bytes+CASE WHEN NEW.state='done' AND NOT NEW.skipped AND NEW.action IN ('copy','move_copy')
         THEN (NEW.body::jsonb->'object'->>'size')::bigint ELSE 0 END WHERE job=NEW.job;
 END IF;
 RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS rc_add ON rc_tasks;
CREATE TRIGGER rc_add AFTER INSERT ON rc_tasks REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION rc_count_tasks();
DROP TRIGGER IF EXISTS rc_transition ON rc_tasks;
CREATE TRIGGER rc_transition AFTER UPDATE OF state ON rc_tasks FOR EACH ROW WHEN(OLD.state<>NEW.state) EXECUTE FUNCTION rc_count_tasks();
COMMIT;
CREATE TABLE IF NOT EXISTS rc_uploads(task_id bigint PRIMARY KEY REFERENCES rc_tasks(id),upload_id text NOT NULL,part_size bigint NOT NULL);
CREATE TABLE IF NOT EXISTS rc_parts(task_id bigint REFERENCES rc_uploads(task_id) ON DELETE CASCADE,part int,body text NOT NULL,PRIMARY KEY(task_id,part));
