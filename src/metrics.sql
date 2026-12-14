CREATE INDEX IF NOT EXISTS task_errors ON tasks(job_id,id) WHERE error IS NOT NULL;
CREATE TABLE IF NOT EXISTS job_metrics(
 job TEXT PRIMARY KEY,started INTEGER NOT NULL,updated INTEGER NOT NULL,
 total INTEGER NOT NULL DEFAULT 0,running INTEGER NOT NULL DEFAULT 0,done INTEGER NOT NULL DEFAULT 0,
 failed INTEGER NOT NULL DEFAULT 0,bytes INTEGER NOT NULL DEFAULT 0,skipped INTEGER NOT NULL DEFAULT 0,
 scanned INTEGER NOT NULL DEFAULT 0);
CREATE TRIGGER IF NOT EXISTS metric_start AFTER INSERT ON jobs BEGIN
 INSERT INTO job_metrics(job,started,updated) VALUES(NEW.id,cast(unixepoch('subsec')*1000 as integer),cast(unixepoch('subsec')*1000 as integer));
END;
CREATE TRIGGER IF NOT EXISTS metric_add AFTER INSERT ON tasks BEGIN
 UPDATE job_metrics SET total=total+1,scanned=scanned+(NEW.action IN ('copy','move_copy','rename_local','check','sum_check')) WHERE job=NEW.job_id;
END;
CREATE TRIGGER IF NOT EXISTS metric_state AFTER UPDATE OF state ON tasks WHEN OLD.state!=NEW.state BEGIN
 UPDATE job_metrics SET
   updated=cast(unixepoch('subsec')*1000 as integer),
   running=running+(NEW.state='running')-(OLD.state='running'),
   done=done+(NEW.state='done')-(OLD.state='done'),
   failed=failed+(NEW.state='failed')-(OLD.state='failed'),
   skipped=skipped+NEW.skipped-OLD.skipped,
   bytes=bytes+CASE WHEN NEW.state='done' AND NOT NEW.skipped AND NEW.action IN ('copy','move_copy')
                    THEN json_extract(NEW.body,'$.object.size') ELSE 0 END
 WHERE job=NEW.job_id;
END;
INSERT INTO job_metrics
 SELECT j.id,cast(unixepoch('subsec')*1000 as integer),cast(unixepoch('subsec')*1000 as integer),
        count(t.id),count(*) FILTER(WHERE t.state='running'),count(*) FILTER(WHERE t.state='done'),
        count(*) FILTER(WHERE t.state='failed'),
        coalesce(sum(CASE WHEN t.state='done' AND NOT t.skipped AND t.action IN ('copy','move_copy') THEN json_extract(t.body,'$.object.size') ELSE 0 END),0),
        coalesce(sum(t.skipped),0), count(*) FILTER(WHERE t.action IN ('copy','move_copy','rename_local','check','sum_check'))
 FROM jobs j LEFT JOIN tasks t ON j.id=t.job_id WHERE NOT EXISTS(SELECT 1 FROM job_metrics m WHERE m.job=j.id) GROUP BY j.id;
