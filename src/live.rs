//! Reload only operational limits, leaving storage identities and task policies fixed.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, RwLock},
};
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limit {
    pub transfers: Option<usize>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub worker_transfers: Option<usize>,
    pub job_transfers: Option<usize>,
    pub jobs: BTreeMap<String, Limit>,
    pub workers: BTreeMap<String, Limit>,
}
impl Settings {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.worker_transfers.is_none_or(|v| v <= 256),
            "runtime.worker_transfers must be in 0..=256"
        );
        ensure!(
            self.job_transfers.is_none_or(|v| v <= 65536),
            "runtime.job_transfers must be in 0..=65536"
        );
        for (id, limit) in &self.jobs {
            ensure!(
                !id.is_empty()
                    && id != "*"
                    && id.len() <= 256
                    && limit.transfers.is_none_or(|v| v <= 65536),
                "invalid runtime job limit"
            );
        }
        for (id, limit) in &self.workers {
            ensure!(
                !id.is_empty() && id.len() <= 256 && limit.transfers.is_none_or(|v| v <= 256),
                "invalid runtime worker limit"
            );
        }
        Ok(())
    }
    pub fn worker(&self, id: &str) -> Option<usize> {
        self.workers.get(id).and_then(|v| v.transfers).or_else(|| {
            id.rsplit_once('.')
                .and_then(|(parent, _)| self.workers.get(parent))
                .and_then(|v| v.transfers)
        })
    }
}
#[derive(Deserialize, Default)]
struct Document {
    #[serde(default)]
    runtime: Settings,
}
#[derive(Clone)]
pub struct Control {
    inner: Arc<RwLock<Settings>>,
    pub configured: bool,
}
impl Control {
    pub fn new(initial: Settings, configured: bool) -> Result<Self> {
        initial.validate()?;
        Ok(Self {
            inner: Arc::new(RwLock::new(initial)),
            configured,
        })
    }
    pub fn settings(&self) -> Settings {
        self.inner.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    async fn read(path: &std::path::Path) -> Result<Settings> {
        let bytes = tokio::fs::read(path)
            .await
            .context("read runtime configuration")?;
        ensure!(
            bytes.len() <= 1024 * 1024,
            "runtime configuration exceeds 1 MiB"
        );
        let value: Document = toml::from_str(std::str::from_utf8(&bytes)?)?;
        value.runtime.validate()?;
        Ok(value.runtime)
    }
    pub async fn start(
        path: Option<PathBuf>,
        initial: Settings,
        queue: Option<Arc<crate::queue::Queue>>,
    ) -> Result<(Self, Option<tokio::task::JoinHandle<()>>)> {
        let configured = path.is_some() || !initial_is_default(&initial);
        let settings = if let Some(path) = &path {
            Self::read(path).await?
        } else {
            initial
        };
        let control = Self::new(settings, configured)?;
        if let Some(queue) = &queue {
            queue.set_live_limits(&control.settings())?;
        }
        let Some(path) = path else {
            return Ok((control, None));
        };
        let copy = control.clone();
        let task = tokio::spawn(async move {
            let mut last_error = String::new();
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                let result = async {
                    let next = Self::read(&path).await?;
                    if next != copy.settings() {
                        if let Some(queue) = &queue {
                            queue.set_live_limits(&next)?;
                        }
                        *copy.inner.write().unwrap_or_else(|e| e.into_inner()) = next;
                        eprintln!("runtime concurrency limits reloaded");
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                match result {
                    Ok(()) => last_error.clear(),
                    Err(error) => {
                        let text = format!("{error:#}");
                        if text != last_error {
                            eprintln!(
                                "runtime configuration rejected; retaining previous limits: {text}"
                            );
                            last_error = text;
                        }
                    }
                }
            }
        });
        Ok((control, Some(task)))
    }
}
fn initial_is_default(settings: &Settings) -> bool {
    *settings == Settings::default()
}
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("SIGTERM handler");
        tokio::select! { _=tokio::signal::ctrl_c()=>(),_=terminate.recv()=>() }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
