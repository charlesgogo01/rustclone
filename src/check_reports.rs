//! Rclone report formatting is shared by direct checks and durable result exports.
use crate::{
    checking::{Category, Observation},
    engine,
    model::*,
    storage::Config,
};
use anyhow::{Result, ensure};
use futures::{StreamExt, stream};
use std::io::Write;

#[derive(Debug, Default, clap::Args)]
pub struct Files {
    #[arg(long, overrides_with = "combined")]
    pub combined: Option<String>,
    #[arg(long, overrides_with = "missing_on_src")]
    pub missing_on_src: Option<String>,
    #[arg(long, overrides_with = "missing_on_dst")]
    pub missing_on_dst: Option<String>,
    #[arg(long = "match", overrides_with = "match_file")]
    pub match_file: Option<String>,
    #[arg(long, overrides_with = "differ")]
    pub differ: Option<String>,
    #[arg(long = "error", overrides_with = "error_file")]
    pub error_file: Option<String>,
}
impl Files {
    fn paths(&self) -> [(Option<Category>, &Option<String>); 6] {
        [
            (None, &self.combined),
            (Some(Category::MissingOnSrc), &self.missing_on_src),
            (Some(Category::MissingOnDst), &self.missing_on_dst),
            (Some(Category::Match), &self.match_file),
            (Some(Category::Differ), &self.differ),
            (Some(Category::Error), &self.error_file),
        ]
    }
    pub fn active(&self) -> bool {
        self.paths()
            .iter()
            .any(|(_, p)| p.as_ref().is_some_and(|s| !s.is_empty()))
    }
    pub fn stdout(&self) -> bool {
        self.paths().iter().any(|(_, p)| p.as_deref() == Some("-"))
    }
    pub fn open(&self) -> Result<Writer> {
        let mut sinks = Vec::new();
        for (category, path) in self.paths() {
            let Some(path) = path.as_deref().filter(|p| !p.is_empty()) else {
                continue;
            };
            let output: Box<dyn Write> = if path == "-" {
                Box::new(std::io::stdout())
            } else {
                Box::new(std::fs::File::create(path)?)
            };
            sinks.push((category, output));
        }
        Ok(Writer { sinks })
    }
}
pub struct Writer {
    sinks: Vec<(Option<Category>, Box<dyn Write>)>,
}
impl Writer {
    pub fn write(&mut self, key: &str, result: &Observation) -> Result<()> {
        // Upstream writes the category report before its combined report.
        for (category, out) in &mut self.sinks {
            if *category == Some(result.category) {
                out.write_all(format!("{key}\n").as_bytes())?;
            }
        }
        for (category, out) in &mut self.sinks {
            if category.is_none() {
                out.write_all(format!("{} {key}\n", result.category.sigil()).as_bytes())?;
            }
        }
        Ok(())
    }
    pub fn flush(&mut self) -> Result<()> {
        for (_, sink) in &mut self.sinks {
            sink.flush()?;
        }
        Ok(())
    }
}

pub async fn run(config: &Config, plan: &Plan, concurrency: usize, files: &Files) -> Result<()> {
    ensure!(
        plan.mode == Mode::Check && plan.transfer.check.as_ref().is_some_and(|s| s.reports),
        "structured check plan required"
    );
    ensure!(
        (1..=256).contains(&concurrency),
        "transfers must be in 1..=256"
    );
    let mut writer = files.open()?;
    let mut checks = stream::iter(&plan.tasks)
        .map(|task| async move {
            let observation = match engine::execute_with_journal(config, task, None).await {
                Ok(outcome) => outcome.check_result.unwrap_or_else(|| {
                    Observation::error(&anyhow::anyhow!(
                        "structured check executor returned no result"
                    ))
                }),
                Err(e) => Observation::error(&e),
            };
            (task, observation)
        })
        .buffer_unordered(concurrency);
    let mut errors = Vec::new();
    while let Some((task, result)) = checks.next().await {
        writer.write(&task.object.key, &result)?;
        if let Some(message) = result.message {
            errors.push(format!("{}: {message}", task.object.key));
        }
    }
    writer.flush()?;
    ensure!(
        errors.is_empty(),
        "{} check errors:\n{}",
        errors.len(),
        errors.join("\n")
    );
    Ok(())
}
