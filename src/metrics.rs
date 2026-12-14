//! Durable per-job gauges. Never put paths, credentials, or object keys in labels.
use std::fmt::Write;
pub(crate) struct Sample {
    pub job: String,
    pub state: String,
    pub started: i64,
    pub updated: i64,
    pub total: i64,
    pub running: i64,
    pub done: i64,
    pub failed: i64,
    pub bytes: i64,
    pub skipped: i64,
    pub scanned: i64,
}
impl Sample {
    fn values(&self, now: i64) -> [f64; 11] {
        let scanning = matches!(self.state.as_str(), "planning" | "scanning");
        let active = scanning || self.state == "running";
        let end = if active { now } else { self.updated };
        let elapsed = ((end - self.started).max(1) as f64) / 1000.;
        let remaining = if active {
            self.total - self.done - self.failed
        } else {
            0
        };
        let attempts = self.done + self.failed;
        let eta = if self.state == "succeeded" {
            0.
        } else if self.state == "running" && self.done > 0 {
            elapsed * remaining as f64 / self.done as f64
        } else {
            f64::NAN
        };
        [
            self.scanned as f64,
            scanning as u8 as f64,
            remaining as f64,
            self.running as f64,
            self.done as f64,
            self.failed as f64,
            self.skipped as f64,
            self.bytes as f64,
            self.bytes as f64 / elapsed,
            self.failed as f64 / attempts.max(1) as f64,
            eta,
        ]
    }
}
pub(crate) fn render(samples: &[Sample], cap: usize, throttles: u64) -> String {
    let mut text = format!(
        "# TYPE rustclone_scan_concurrency_limit gauge\nrustclone_scan_concurrency_limit {cap}\n# TYPE rustclone_scan_throttles_total counter\nrustclone_scan_throttles_total {throttles}\n"
    );
    let now = crate::queue::now_ms();
    let values: Vec<_> = samples.iter().map(|s| s.values(now)).collect();
    for (i, name) in [
        "scanned_objects",
        "scanning",
        "remaining_tasks",
        "running_tasks",
        "done_tasks",
        "failed_tasks",
        "skipped_tasks",
        "transferred_bytes",
        "bytes_per_second",
        "failure_ratio",
        "eta_seconds",
    ]
    .into_iter()
    .enumerate()
    {
        writeln!(text, "# TYPE rustclone_{name} gauge").unwrap();
        for (sample, values) in samples.iter().zip(&values) {
            let job = sample
                .job
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            writeln!(text, "rustclone_{name}{{job_id=\"{job}\"}} {}", values[i]).unwrap();
        }
    }
    text
}
