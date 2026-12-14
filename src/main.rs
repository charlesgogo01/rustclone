use anyhow::{Context, Result, ensure};
use clap::builder::TypedValueParser;
use clap::{Parser, Subcommand};
use rustclone::{
    cluster::{self, Client, Submit},
    engine,
    listing::{self, Hash},
    model::Mode,
    queue::Queue,
    storage::Config,
};
use std::{net::SocketAddr, path::PathBuf, sync::Arc};

#[derive(Parser)]
#[command(
    version,
    about = "Rust copy/sync/check, TOS/S3 and durable multi-machine workers"
)]
struct Cli {
    #[arg(long, global = true)]
    runtime_config: Option<PathBuf>,
    #[arg(long, global = true)]
    atomic_scan: bool,
    #[arg(long, global = true)]
    list_directory: Option<String>,
    #[arg(long, global = true, default_value = "auto")]
    list_format: String,
    #[arg(long, global = true, requires = "list_directory")]
    list_schema: Option<String>,
    #[arg(long, global = true, requires = "list_directory")]
    list_raw_keys: bool,
    #[arg(long, global = true, default_value = "auto")]
    list_key_mode: String,
    #[arg(long, global = true, requires = "list_directory")]
    list_root: Option<String>,
    #[arg(long, alias = "background", global = true)]
    daemon: bool,
    #[arg(long, global = true)]
    log_file: Option<PathBuf>,
    #[arg(long, global = true)]
    pid_file: Option<PathBuf>,
    #[arg(long, global = true)]
    inventory_manifest: Option<String>,
    #[arg(long, global = true, requires = "inventory_manifest")]
    inventory_root: Option<String>,
    #[command(flatten)]
    filters: rustclone::filter::Args,
    #[command(flatten)]
    transfer: rustclone::comparison::Spec,
    #[arg(long, global = true, value_parser=clap::builder::OsStringValueParser::new().map(PathBuf::from))]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List configured native and unsupported remote names without exposing credentials
    Listremotes,
    /// Native backend operations (crypt encode/decode)
    Backend {
        command: String,
        path: String,
        #[arg(allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Copy filesystem files with bounded partitions and resumable local workers.
    Filecopy(rustclone::filecopy::Local),
    /// Submit a filesystem copy to distributed workers sharing the same paths.
    FilecopySubmit {
        source: String,
        destination: String,
        #[arg(long)]
        coordinator: String,
        #[command(flatten)]
        schedule: rustclone::filecopy::Schedule,
    },
    Copy(Transfer),
    Copyto(Transfer),
    Move(Transfer),
    Moveto(Transfer),
    Sync(Transfer),
    Check(Check),
    Checksum {
        hash_type: String,
        #[command(flatten)]
        input: Check,
    },
    /// List objects as JSON (native configured backends)
    List {
        path: String,
    },
    /// List file sizes and paths recursively
    Ls {
        path: String,
    },
    /// List paths and sizes in a parseable format
    Lsf {
        #[command(flatten)]
        listing: Listing,
        #[arg(long, short = 'F', default_value = "p")]
        format: String,
        #[arg(long, short = 's', default_value = ";")]
        separator: String,
        #[arg(long, default_value_t=true, action=clap::ArgAction::Set)]
        dir_slash: bool,
    },
    /// List native files and directories using Rclone-compatible JSON fields
    Lsjson {
        #[command(flatten)]
        listing: Listing,
        #[arg(long)]
        stat: bool,
        #[arg(long)]
        hash: bool,
        #[arg(long)]
        hash_type: Vec<String>,
        #[arg(long)]
        no_modtime: bool,
        #[arg(long)]
        no_mimetype: bool,
    },
    Size {
        path: String,
        #[arg(long)]
        json: bool,
    },
    /// Stream file contents or byte ranges to standard output
    Cat {
        path: String,
        #[arg(long)]
        head: Option<u64>,
        #[arg(long)]
        tail: Option<u64>,
        #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
        offset: i64,
        #[arg(long, allow_hyphen_values = true)]
        count: Option<i64>,
        #[arg(long, default_value = "")]
        separator: String,
    },
    /// Print stored backend hashes or stream downloaded content
    Hashsum {
        hash_type: Option<String>,
        #[command(flatten)]
        input: rustclone::hash_commands::Input,
    },
    Md5sum(rustclone::hash_commands::Input),
    Sha1sum(rustclone::hash_commands::Input),
    /// Start the durable coordinator (use TLS reverse proxy across untrusted networks)
    #[command(alias = "master")]
    Serve {
        #[arg(long, default_value = "127.0.0.1:7878")]
        listen: SocketAddr,
        #[arg(long, default_value = "rustclone.db")]
        db: PathBuf,
        /// Use the PostgreSQL DSN in this environment variable instead of SQLite.
        #[arg(long, conflicts_with = "db")]
        postgres_env: Option<String>,
        /// Require publication permits and block retries if a publishing worker is lost.
        #[arg(long)]
        strict_fencing: bool,
        /// Persist supported streaming copy cursors and recover them on restart.
        #[arg(long)]
        resume_scans: bool,
        #[arg(long, default_value_t = 30)]
        lease_seconds: u64,
        #[arg(long, default_value_t = 3)]
        max_attempts: u32,
    },
    /// Inspect or stop a process started with --pid-file.
    Process {
        action: String,
    },
    Worker {
        #[arg(long, default_value_t = 1)]
        processes: usize,
        #[arg(long)]
        worker_id: Option<String>,
        #[arg(long)]
        coordinator: String,
        #[arg(long, default_value_t = 4)]
        transfers: usize,
        #[arg(long)]
        idle_exit_seconds: Option<u64>,
    },
    Submit {
        source: String,
        destination: String,
        #[arg(long, value_enum, default_value_t = Mode::Copy)]
        mode: Mode,
        #[arg(long)]
        coordinator: String,
        #[command(flatten)]
        check: rustclone::checking::Spec,
        #[arg(long, short = 'C')]
        checkfile: Option<String>,
    },
    Status {
        job_id: String,
        #[arg(long)]
        coordinator: String,
        #[arg(long)]
        wait: bool,
        #[command(flatten)]
        reports: rustclone::check_reports::Files,
    },
    Retry {
        job_id: String,
        #[arg(long)]
        coordinator: String,
    },
    /// Release a failed/abandoned job only after stopping its old workers and subprocesses
    Cancel {
        job_id: String,
        #[arg(long)]
        coordinator: String,
        #[arg(long, required = true)]
        workers_stopped: bool,
    },
    /// Explicit compatibility bridge: passes all arguments unchanged to upstream rclone
    Compat {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

#[derive(clap::Args)]
struct Transfer {
    source: String,
    destination: String,
    #[arg(long, default_value_t = 4)]
    transfers: usize,
    #[arg(long, default_value_t = 1)]
    processes: usize,
    #[arg(long)]
    db: Option<PathBuf>,
    #[arg(long)]
    dry_run: bool,
}
#[derive(clap::Args)]
struct Check {
    #[arg(long, short = 'C')]
    checkfile: Option<String>,
    #[command(flatten)]
    transfer: Transfer,
    #[command(flatten)]
    check: rustclone::checking::Spec,
    #[command(flatten)]
    reports: rustclone::check_reports::Files,
    #[arg(long, default_value_t = 8)]
    checkers: usize,
}

#[derive(clap::Args)]
struct Listing {
    path: String,
    #[arg(long, short = 'R')]
    recursive: bool,
    #[arg(long, conflicts_with = "dirs_only")]
    files_only: bool,
    #[arg(long, conflicts_with = "files_only")]
    dirs_only: bool,
}
impl Listing {
    fn options(&self) -> listing::Options {
        listing::Options {
            recursive: self.recursive,
            files_only: self.files_only,
            dirs_only: self.dirs_only,
            ..Default::default()
        }
    }
}

async fn run_check(config: &mut Config, input: Check) -> Result<()> {
    let mut check = input.check;
    check.reports = true;
    check.checkfile = input
        .checkfile
        .filter(|s| !s.is_empty())
        .map(|h| Hash::parse(&h).map(|h| h.name().to_owned()))
        .transpose()?;
    config.transfer.extended_hashes = check
        .checkfile
        .as_deref()
        .map(Hash::parse)
        .transpose()?
        .is_some_and(Hash::extended);
    config.transfer.check = Some(check);
    let plan = engine::plan(
        config,
        &input.transfer.source,
        &input.transfer.destination,
        Mode::Check,
    )
    .await?;
    if input.transfer.dry_run {
        println!("{}", serde_json::to_string_pretty(&plan)?);
    } else {
        rustclone::check_reports::run(config, &plan, input.checkers, &input.reports).await?;
        eprintln!("{} checks: succeeded", plan.tasks.len());
    }
    Ok(())
}

fn token() -> Result<String> {
    std::env::var("RUSTCLONE_CLUSTER_TOKEN").context("set RUSTCLONE_CLUSTER_TOKEN (16+ characters)")
}

async fn transfer(config: &Config, input: Transfer, mode: Mode) -> Result<()> {
    if input.dry_run {
        let plan =
            rustclone::pipeline::preview(config, &input.source, &input.destination, mode).await?;
        println!("{}", serde_json::to_string_pretty(&plan)?);
        return Ok(());
    }
    let temporary = tempfile::tempdir()?;
    let db = input.db.unwrap_or_else(|| {
        if std::env::var_os("RUSTCLONE_DAEMON_CHILD").is_some() {
            PathBuf::from("rustclone-jobs.db")
        } else {
            temporary.path().join("jobs.db")
        }
    });
    rustclone::pipeline::validate_database(config, &db, &input.source, &input.destination)?;
    let queue = Arc::new(Queue::open(&db, 30000, 3)?);
    eprintln!("migration database {}", db.display());
    let status = rustclone::pipeline::local_command(
        queue,
        config.clone(),
        input.source,
        input.destination,
        mode,
        input.transfers,
        input.processes,
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&status)?);
    ensure!(
        status.state == "succeeded",
        "migration failed: {}",
        status.errors.join("; ")
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    // Parse compatibility arguments before clap so upstream global flags pass unchanged.
    let raw: Vec<_> = std::env::args_os().skip(1).collect();
    if raw.first().is_some_and(|arg| arg == "compat") {
        return compat(raw.into_iter().skip(1));
    }
    let cli = Cli::parse();
    if let Command::Compat { args } = &cli.command {
        return compat(args.iter().map(std::ffi::OsString::from));
    }
    if let Command::Process { action } = &cli.command {
        ensure!(
            matches!(action.as_str(), "status" | "stop"),
            "process action must be status or stop"
        );
        return rustclone::daemon::manage(
            cli.pid_file
                .as_deref()
                .context("process requires --pid-file")?,
            action == "stop",
        );
    }
    let role = match &cli.command {
        Command::Serve { .. } => Some("master"),
        Command::Worker { .. } => Some("worker"),
        Command::Filecopy(_) => Some("filecopy"),
        Command::Copy(_)
        | Command::Copyto(_)
        | Command::Move(_)
        | Command::Moveto(_)
        | Command::Sync(_) => Some("migration"),
        _ => None,
    };
    if cli.daemon && std::env::var_os("RUSTCLONE_DAEMON_CHILD").is_none() {
        return rustclone::daemon::launch(
            role.context("background mode is supported for master, worker and migrations")?,
            cli.log_file.as_deref(),
            cli.pid_file.as_deref(),
        );
    }
    let _pid_guard = rustclone::daemon::guard(cli.pid_file.as_deref())?;
    let mut config = Config::load(cli.config.as_deref())?;
    config.invocation_file = cli.config.clone();
    config.runtime_file = cli.runtime_config.or_else(|| {
        cli.config
            .clone()
            .filter(|p| p.extension().is_some_and(|v| v == "toml"))
    });
    config.streaming = !cli.atomic_scan;
    ensure!(
        cli.list_directory.is_none() || cli.inventory_manifest.is_none(),
        "choose list-directory or inventory-manifest input"
    );
    if let Some(directory) = cli.list_directory {
        let spec = rustclone::listdir::Spec {
            directory,
            format: cli.list_format,
            schema: cli.list_schema,
            key_mode: cli.list_key_mode,
            root: cli.list_root,
            only_file: None,
            raw_keys: cli.list_raw_keys,
            manifest_source: None,
        };
        spec.validate()?;
        ensure!(
            !cli.atomic_scan,
            "list-directory input uses streaming scans"
        );
        config.list_directory = Some(spec);
    }
    config.filter = rustclone::filter::Filter::new(cli.filters.resolve()?)?;
    config.inventory = cli
        .inventory_manifest
        .map(|manifest| rustclone::inventory::Spec {
            manifest,
            root: cli.inventory_root,
        });
    config.transfer = cli.transfer;
    config.transfer.stored_hashes = config.transfer.checksum;
    config.transfer.cloud_hashes = config.transfer.checksum;
    if !config.transfer.active()
        && matches!(
            &cli.command,
            Command::Filecopy(rustclone::filecopy::Local { resume: None, .. })
                | Command::FilecopySubmit { .. }
                | Command::Copy(_)
                | Command::Copyto(_)
                | Command::Move(_)
                | Command::Moveto(_)
                | Command::Sync(_)
                | Command::Submit {
                    mode: Mode::Copy | Mode::CopyTo | Mode::Move | Mode::MoveTo | Mode::Sync,
                    ..
                }
        )
    {
        config.transfer.native_default = true;
    }

    let endpoints = match &cli.command {
        Command::Copy(t)
        | Command::Copyto(t)
        | Command::Move(t)
        | Command::Moveto(t)
        | Command::Sync(t) => Some((&t.source, &t.destination)),
        Command::Check(c) | Command::Checksum { input: c, .. } => {
            Some((&c.transfer.source, &c.transfer.destination))
        }
        Command::Submit {
            source,
            destination,
            ..
        } => Some((source, destination)),
        _ => None,
    };
    if let Some((source, destination)) = endpoints {
        config.transfer.obs = config.uses_obs(source)? || config.uses_obs(destination)?;
    }
    ensure!(
        config.list_directory.is_none()
            || endpoints.is_some()
            || matches!(
                &cli.command,
                Command::Filecopy(_) | Command::FilecopySubmit { .. }
            ),
        "list-directory is only supported for migrations"
    );
    ensure!(
        config.list_directory.is_none()
            || !matches!(
                &cli.command,
                Command::Check(_)
                    | Command::Checksum { .. }
                    | Command::Submit {
                        mode: Mode::Check,
                        ..
                    }
            ),
        "list-directory is not supported for check/checksum commands"
    );
    ensure!(
        config.inventory.is_none() || endpoints.is_some(),
        "inventory input is only supported for transfer/check/submit commands"
    );
    ensure!(
        !config.transfer.active()
            || !matches!(&cli.command, Command::Serve { .. } | Command::Worker { .. }),
        "apply transfer policies to the command or submit request, not to a coordinator or worker"
    );
    ensure!(
        !config.filter.spec().active()
            || !matches!(&cli.command, Command::Serve { .. } | Command::Worker { .. }),
        "apply filters to the command or submit request, not to a coordinator or worker"
    );
    match cli.command {
        Command::Backend {
            command,
            path,
            args,
        } => {
            ensure!(
                matches!(command.as_str(), "encode" | "decode"),
                "native backend supports crypt encode and decode"
            );
            for name in
                rustclone::crypt::transform_names(&config, &path, command == "decode", &args)?
            {
                println!("{name}");
            }
        }
        Command::Listremotes => {
            let names: std::collections::BTreeSet<_> = config
                .remotes
                .keys()
                .chain(config.services.keys())
                .chain(config.bridges.keys())
                .chain(config.aliases.keys())
                .chain(config.rclone_s3.keys())
                .chain(config.rclone_azure.keys())
                .chain(config.rclone_gcs.keys())
                .chain(config.crypts.keys())
                .chain(config.unsupported_remotes.keys())
                .collect();
            for name in &config.remote_order {
                if names.contains(name) {
                    println!("{name}:");
                }
            }
            for name in names
                .into_iter()
                .filter(|name| !config.remote_order.contains(name))
            {
                println!("{name}:");
            }
        }
        Command::Filecopy(options) => {
            if options.resume.is_some() {
                ensure!(
                    !config.transfer.active() && !config.filter.spec().active(),
                    "resume uses saved policies and filters; do not pass new ones"
                );
            }
            rustclone::filecopy::local(config, options).await?;
        }
        Command::FilecopySubmit {
            source,
            destination,
            coordinator,
            schedule,
        } => {
            schedule.validate()?;
            config.transfer.file_jobs = Some(schedule);
            let submitted = Client::new(&coordinator, token()?)?
                .submit(&Submit {
                    streaming: config.streaming,
                    list_directory: config.list_directory.clone(),
                    inventory: None,
                    transfer: config.transfer.clone(),
                    native_crypt: false,
                    crypt_config_digest: None,
                    filters: config.filter.spec().clone(),
                    source,
                    destination,
                    mode: Mode::Copy,
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&submitted)?);
        }
        Command::Copy(input) => transfer(&config, input, Mode::Copy).await?,
        Command::Copyto(input) => transfer(&config, input, Mode::CopyTo).await?,
        Command::Move(input) => transfer(&config, input, Mode::Move).await?,
        Command::Moveto(input) => transfer(&config, input, Mode::MoveTo).await?,
        Command::Sync(input) => transfer(&config, input, Mode::Sync).await?,
        Command::Check(input) => run_check(&mut config, input).await?,
        Command::Checksum {
            hash_type,
            mut input,
        } => {
            ensure!(
                input.checkfile.is_none(),
                "checksum hash is positional; use check --checkfile for the flag form"
            );
            input.checkfile = Some(hash_type);
            run_check(&mut config, input).await?;
        }
        Command::List { path } => {
            let selected = rustclone::source::resolve(&config, &path).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &rustclone::source::objects(
                        &config,
                        &selected,
                        config.is_bridge(&selected.endpoint)
                    )
                    .await?
                )?
            );
        }
        Command::Ls { path } => {
            let options = listing::Options {
                recursive: true,
                files_only: true,
                ..Default::default()
            };
            for item in listing::items(&config, &path, &options).await? {
                println!("{:>9} {}", item.size, item.path);
            }
        }
        Command::Lsf {
            listing: args,
            format,
            separator,
            dir_slash,
        } => {
            ensure!(
                format.chars().all(|c| "pstm".contains(c)),
                "native lsf supports format characters p, s, t and m"
            );
            for item in listing::items(&config, &args.path, &args.options()).await? {
                println!(
                    "{}",
                    listing::formatted(&item, &format, &separator, dir_slash)?
                );
            }
        }
        Command::Lsjson {
            listing: args,
            stat,
            hash,
            hash_type,
            no_modtime,
            no_mimetype,
        } => {
            let mut options = args.options();
            options.no_modtime = no_modtime;
            options.no_mimetype = no_mimetype;
            options.hashes = hash_type
                .iter()
                .map(|h| Hash::parse(h))
                .collect::<Result<Vec<_>>>()?;
            if hash && options.hashes.is_empty() {
                options.all_hashes = true;
                options.hashes = Hash::ALL.to_vec();
            }
            if stat {
                println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &listing::stat(&config, &args.path, &options).await?
                    )?
                );
            } else {
                println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &listing::items(&config, &args.path, &options).await?
                    )?
                );
            }
        }
        Command::Size { path, json } => {
            let result = listing::size(&config, &path).await?;
            if json {
                println!("{}", serde_json::to_string(&result)?);
            } else {
                println!("{}", result.human());
            }
        }
        Command::Cat {
            path,
            head,
            tail,
            offset,
            count,
            separator,
        } => {
            let options = listing::CatOptions {
                head: head.filter(|n| *n > 0),
                tail: tail.filter(|n| *n > 0),
                offset,
                count: count.filter(|n| *n >= 0).map(|n| n as u64),
                separator,
            };
            listing::cat(&config, &path, &options, &mut tokio::io::stdout()).await?;
        }
        Command::Hashsum { hash_type, input } => {
            if let Some(hash) = hash_type {
                rustclone::hash_commands::run(&config, Hash::parse(&hash)?, &input).await?;
            } else {
                println!("Supported hashes are:");
                for hash in Hash::ALL {
                    println!("- {}", hash.name());
                }
            }
        }
        Command::Md5sum(input) => rustclone::hash_commands::run(&config, Hash::Md5, &input).await?,
        Command::Sha1sum(input) => {
            rustclone::hash_commands::run(&config, Hash::Sha1, &input).await?
        }
        Command::Serve {
            listen,
            db,
            postgres_env,
            strict_fencing,
            resume_scans,
            lease_seconds,
            max_attempts,
        } => {
            ensure!(
                (1..=86400).contains(&lease_seconds),
                "lease seconds must be in 1..=86400"
            );
            config.strict_fencing = strict_fencing || postgres_env.is_some();
            config.resume_scans = resume_scans;
            let ms = lease_seconds as i64 * 1000;
            let queue = match postgres_env {
                Some(name) => {
                    Queue::postgres(
                        &std::env::var(&name)
                            .with_context(|| format!("missing PostgreSQL DSN in {name}"))?,
                        ms,
                        max_attempts,
                    )
                    .await?
                }
                None => Queue::open(&db, ms, max_attempts)?,
            };
            cluster::serve(listen, Arc::new(queue), config, token()?).await?;
        }
        Command::Worker {
            coordinator,
            transfers,
            idle_exit_seconds,
            processes,
            worker_id,
        } => {
            let id = worker_id.unwrap_or_else(|| format!("worker-{}", std::process::id()));
            if processes == 1 {
                cluster::worker_with_id(
                    config,
                    Client::new(&coordinator, token()?)?,
                    transfers,
                    idle_exit_seconds,
                    id,
                )
                .await?;
            } else {
                ensure!(
                    idle_exit_seconds.is_none(),
                    "idle-exit-seconds is for individual workers, not a process supervisor"
                );
                rustclone::daemon::supervise(
                    config,
                    coordinator,
                    token()?,
                    transfers,
                    processes,
                    id,
                )
                .await?;
            }
        }
        Command::Process { .. } => unreachable!(),
        Command::Submit {
            source,
            destination,
            mode,
            coordinator,
            check,
            checkfile,
        } => {
            ensure!(
                mode == Mode::Check || !check.download && !check.one_way && checkfile.is_none(),
                "--download and --one-way require --mode check"
            );
            if mode == Mode::Check {
                let mut check = check;
                check.reports = true;
                check.checkfile = checkfile
                    .filter(|s| !s.is_empty())
                    .map(|h| Hash::parse(&h).map(|h| h.name().to_owned()))
                    .transpose()?;
                config.transfer.extended_hashes = check
                    .checkfile
                    .as_deref()
                    .map(Hash::parse)
                    .transpose()?
                    .is_some_and(Hash::extended);
                config.transfer.check = Some(check);
            }
            let result = Client::new(&coordinator, token()?)?
                .submit(&Submit {
                    streaming: config.streaming && mode != Mode::Check,
                    list_directory: config.list_directory.clone(),
                    inventory: config.inventory.clone(),
                    transfer: config.transfer.clone(),
                    native_crypt: config.uses_crypt(&source)? || config.uses_crypt(&destination)?,
                    crypt_config_digest: if config.uses_crypt(&source)?
                        || config.uses_crypt(&destination)?
                    {
                        Some(config.fingerprint()?)
                    } else {
                        None
                    },
                    filters: config.filter.spec().clone(),
                    source,
                    destination,
                    mode,
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
        Command::Status {
            job_id,
            coordinator,
            wait,
            reports,
        } => {
            let client = Client::new(&coordinator, token()?)?;
            loop {
                let status = client.status(&job_id).await?;
                if !wait || !matches!(status.state.as_str(), "running" | "planning" | "scanning") {
                    if reports.active() {
                        client.export_checks(&job_id, &reports).await?;
                    }
                    if reports.stdout() {
                        eprintln!("{}", serde_json::to_string_pretty(&status)?);
                    } else {
                        println!("{}", serde_json::to_string_pretty(&status)?);
                    }
                    ensure!(
                        !matches!(status.state.as_str(), "failed" | "cancelled"),
                        "job {}",
                        status.state
                    );
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
        Command::Retry {
            job_id,
            coordinator,
        } => {
            Client::new(&coordinator, token()?)?.retry(&job_id).await?;
            println!("job requeued");
        }
        Command::Cancel {
            job_id,
            coordinator,
            workers_stopped,
        } => {
            Client::new(&coordinator, token()?)?
                .cancel(&job_id, workers_stopped)
                .await?;
            println!("job cancelled; target reservation released");
        }
        Command::Compat { .. } => unreachable!(),
    }
    Ok(())
}

fn compat(args: impl IntoIterator<Item = std::ffi::OsString>) -> Result<()> {
    let executable = std::env::var("RUSTCLONE_RCLONE_BIN").unwrap_or_else(|_| "rclone".into());
    let version = std::process::Command::new(&executable)
        .arg("version")
        .output()
        .context("compat requires upstream rclone; set RUSTCLONE_RCLONE_BIN")?;
    ensure!(
        version.status.success()
            && String::from_utf8_lossy(&version.stdout).starts_with("rclone v"),
        "compat executable must be upstream rclone"
    );
    let status = std::process::Command::new(executable).args(args).status()?;
    std::process::exit(status.code().unwrap_or(1));
}
