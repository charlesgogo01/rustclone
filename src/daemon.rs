//! Detached service startup with a readiness handshake and owned subprocess cleanup.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
#[derive(Debug, Serialize, Deserialize)]
pub struct Pid {
    pub pid: u32,
    pub instance: String,
}
pub struct Guard {
    _file: File,
}
pub fn guard(path: Option<&Path>) -> Result<Option<Guard>> {
    let Some(path) = path else {
        return Ok(None);
    };
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.try_lock()
        .context("another process owns this pid file")?;
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    serde_json::to_writer(
        &mut file,
        &Pid {
            pid: std::process::id(),
            instance: uuid::Uuid::new_v4().to_string(),
        },
    )?;
    file.flush()?;
    file.sync_all()?;
    Ok(Some(Guard { _file: file }))
}
pub fn ready() -> Result<()> {
    if let Some(path) = std::env::var_os("RUSTCLONE_READY_FILE") {
        let path = PathBuf::from(path);
        let temporary = path.with_extension("ready.tmp");
        std::fs::write(
            &temporary,
            serde_json::to_vec(&serde_json::json!({"pid":std::process::id(),"ready":true}))?,
        )?;
        std::fs::rename(temporary, path)?;
    }
    Ok(())
}
pub fn launch(role: &str, log: Option<&Path>, pid: Option<&Path>) -> Result<()> {
    let log = std::path::absolute(log.unwrap_or(Path::new(&format!("rustclone-{role}.log"))))?;
    let pid = std::path::absolute(pid.unwrap_or(Path::new(&format!("rustclone-{role}.pid"))))?;
    if let Some(parent) = log.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let output = OpenOptions::new().create(true).append(true).open(&log)?;
    let directory = tempfile::tempdir()?;
    let ready = directory.path().join("ready.json");
    let args: Vec<_> = std::env::args_os()
        .skip(1)
        .filter(|a| a != "--daemon" && a != "--background")
        .collect();
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(output.try_clone()?)
        .stderr(output)
        .env("RUSTCLONE_READY_FILE", &ready)
        .env("RUSTCLONE_DAEMON_CHILD", "1")
        .env_remove("RUSTCLONE_PARENT_PID");
    if !std::env::args_os()
        .any(|a| a == "--pid-file" || a.to_string_lossy().starts_with("--pid-file="))
    {
        command.arg("--pid-file").arg(&pid);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    #[cfg(not(unix))]
    anyhow::bail!("background mode requires a Unix platform");
    let mut child = command.spawn().context("start background process")?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(bytes) = std::fs::read(&ready) {
            let value: serde_json::Value = serde_json::from_slice(&bytes)?;
            ensure!(
                value["pid"].as_u64() == Some(u64::from(child.id())),
                "readiness process mismatch"
            );
            println!(
                "{}",
                serde_json::json!({"pid":child.id(),"pid_file":pid,"log_file":log,"ready":true})
            );
            return Ok(());
        }
        if let Some(status) = child.try_wait()? {
            anyhow::bail!(
                "background startup failed ({status}); see {}",
                log.display()
            );
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            anyhow::bail!("background startup timed out; see {}", log.display());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}
pub fn manage(path: &Path, stop: bool) -> Result<()> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .context("open pid file")?;
    let held = match file.try_lock() {
        Ok(()) => false,
        Err(std::fs::TryLockError::WouldBlock) => true,
        Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    Read::by_ref(&mut file).take(8192).read_to_end(&mut bytes)?;
    let state: Pid = serde_json::from_slice(&bytes).context("invalid pid file")?;
    if stop && held {
        ensure!(
            state.pid > 1 && state.pid <= i32::MAX as u32 && state.pid != std::process::id(),
            "invalid target pid"
        );
        #[cfg(unix)]
        ensure!(
            unsafe { libc::kill(state.pid as i32, libc::SIGTERM) } == 0,
            "failed to stop process"
        );
        #[cfg(not(unix))]
        anyhow::bail!("process stop requires Unix");
    }
    println!(
        "{}",
        serde_json::json!({"pid":state.pid,"running":held,"stop_requested":stop&&held})
    );
    Ok(())
}
#[derive(Default)]
pub(crate) struct Children {
    processes: Vec<Child>,
    ready_dir: Option<tempfile::TempDir>,
}
impl Children {
    pub fn spawn_worker(
        &mut self,
        url: &str,
        token: &str,
        transfers: usize,
        id: &str,
        runtime: Option<&Path>,
        config: Option<&Path>,
    ) -> Result<()> {
        let mut command = Command::new(std::env::current_exe()?);
        if let Some(config) = config {
            command.arg("--config").arg(config);
        }
        if let Some(runtime) = runtime {
            command.arg("--runtime-config").arg(runtime);
        }
        command.args([
            "worker",
            "--coordinator",
            url,
            "--transfers",
            &transfers.to_string(),
            "--worker-id",
            id,
        ]);
        if self.ready_dir.is_none() {
            self.ready_dir = Some(tempfile::tempdir()?);
        }
        let marker = self
            .ready_dir
            .as_ref()
            .unwrap()
            .path()
            .join(self.processes.len().to_string());
        command
            .env("RUSTCLONE_PARENT_PID", std::process::id().to_string())
            .env("RUSTCLONE_CLUSTER_TOKEN", token)
            .env("RUSTCLONE_READY_FILE", marker)
            .env_remove("RUSTCLONE_DAEMON_CHILD")
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        self.processes.push(command.spawn()?);
        Ok(())
    }
    pub async fn wait_ready(&mut self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            self.check()?;
            let dir = self.ready_dir.as_ref().context("no workers started")?;
            if (0..self.processes.len()).all(|i| dir.path().join(i.to_string()).is_file()) {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "worker startup timed out");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    pub fn check(&mut self) -> Result<()> {
        for child in &mut self.processes {
            if let Some(status) = child.try_wait()? {
                anyhow::bail!(
                    "worker process {} stopped unexpectedly: {status}",
                    child.id()
                );
            }
        }
        Ok(())
    }
    pub fn stop(&mut self) {
        for child in &mut self.processes {
            if child.try_wait().ok().flatten().is_none() {
                #[cfg(unix)]
                unsafe {
                    libc::kill(child.id() as i32, libc::SIGTERM);
                }
                #[cfg(not(unix))]
                {
                    let _ = child.kill();
                }
            }
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        for child in &mut self.processes {
            while child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill();
            }
            let _ = child.wait();
        }
        self.processes.clear();
    }
}
impl Drop for Children {
    fn drop(&mut self) {
        self.stop();
    }
}
pub async fn supervise(
    config: crate::storage::Config,
    url: String,
    token: String,
    transfers: usize,
    processes: usize,
    id: String,
) -> Result<()> {
    ensure!((1..=64).contains(&processes), "processes must be in 1..=64");
    ensure!(
        (1..=256).contains(&transfers),
        "transfers must be in 1..=256"
    );
    ensure!(
        !id.is_empty() && id.len() <= 250,
        "invalid supervisor worker id"
    );
    // Validate configuration and connectivity before acknowledging background startup.
    config.fingerprint()?;
    crate::cluster::Client::new(&url, token.clone())?
        .probe()
        .await?;
    let (_, watch) =
        crate::live::Control::start(config.runtime_file.clone(), config.runtime.clone(), None)
            .await?;
    if let Some(watch) = watch {
        watch.abort();
    }
    let mut children = Children::default();
    for index in 0..processes {
        children.spawn_worker(
            &url,
            &token,
            transfers,
            &format!("{id}.{index}"),
            config.runtime_file.as_deref(),
            config.invocation_file.as_deref(),
        )?;
    }
    children.wait_ready().await?;
    ready()?;
    let shutdown = crate::live::shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        children.check()?;
        tokio::select! {_=&mut shutdown=>break,_=tokio::time::sleep(Duration::from_millis(300))=>()}
    }
    children.stop();
    Ok(())
}

pub(crate) async fn parent_gone() {
    let Some(parent) = std::env::var("RUSTCLONE_PARENT_PID")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|v| *v > 1)
    else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        #[cfg(unix)]
        if unsafe { libc::getppid() } != parent as i32 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
