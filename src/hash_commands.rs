//! Hash CLI IO/options stay outside comparison and transfer execution.
use crate::{hashing::Algorithm as Hash, model::Mode, source, storage::Config};
use anyhow::{Result, ensure};
use base64::Engine;
use futures::{StreamExt, stream};
use std::io::IsTerminal;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
#[derive(Debug, Default, clap::Args)]
pub struct Input {
    pub path: Option<String>,
    #[arg(long,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false,overrides_with="download",value_parser=crate::comparison::parse_flag)]
    pub download: bool,
    #[arg(long,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false,overrides_with="base64",value_parser=crate::comparison::parse_flag)]
    pub base64: bool,
    #[arg(long, overrides_with = "output_file")]
    pub output_file: Option<String>,
    #[arg(long, short = 'C', overrides_with = "checkfile")]
    pub checkfile: Option<String>,
    #[arg(long,default_value_t=8,value_parser=clap::value_parser!(u16).range(1..=256))]
    pub checkers: u16,
    #[arg(long,default_value_t=4,value_parser=clap::value_parser!(u16).range(1..=256))]
    pub transfers: u16,
}
fn encoded(hex: &str, base64: bool) -> Result<String> {
    Ok(if base64 {
        base64::engine::general_purpose::URL_SAFE.encode(hex::decode(hex)?)
    } else {
        hex.into()
    })
}
async fn output(input: &Input) -> Result<Box<dyn AsyncWrite + Unpin + Send>> {
    Ok(
        match input.output_file.as_deref().filter(|s| !s.is_empty()) {
            Some(path) => Box::new(tokio::fs::File::create(path).await?),
            None => Box::new(tokio::io::stdout()),
        },
    )
}
pub async fn run(config: &Config, hash: Hash, input: &Input) -> Result<()> {
    let stdin = input.path.is_none()
        || input.path.as_deref() == Some("-") && !std::io::stdin().is_terminal();
    let width = if input.base64 {
        hash.size().div_ceil(3) * 4
    } else {
        hash.size() * 2
    };
    if stdin {
        let mut output = output(input).await?;
        let mut state = hash.start();
        let mut stdin = tokio::io::stdin();
        let mut bytes = vec![0u8; 64 * 1024];
        loop {
            let n = stdin.read(&mut bytes).await?;
            if n == 0 {
                break;
            }
            state.update(&bytes[..n]);
        }
        let digest = encoded(&hex::encode(state.finish()), input.base64)?;
        output
            .write_all(format!("{digest:>width$}  -\n").as_bytes())
            .await?;
        output.flush().await?;
        return Ok(());
    }
    let path = input.path.as_deref().unwrap();
    if let Some(sum) = input.checkfile.as_deref().filter(|s| !s.is_empty()) {
        let mut config = config.clone();
        config.transfer.obs = config.uses_obs(sum)? || config.uses_obs(path)?;
        config.transfer.extended_hashes = hash.extended();
        config.transfer.check = Some(crate::checking::Spec {
            checkfile: Some(hash.name().into()),
            reports: true,
            download: input.download,
            ..Default::default()
        });
        let plan = crate::engine::plan(&config, sum, path, Mode::Check).await?;
        return crate::check_reports::run(
            &config,
            &plan,
            usize::from(input.checkers),
            &crate::check_reports::Files {
                combined: Some("-".into()),
                ..Default::default()
            },
        )
        .await;
    }
    let selection = source::resolve(config, path).await?;
    let mut output = output(input).await?;
    let objects =
        source::objects(config, &selection, config.is_bridge(&selection.endpoint)).await?;
    let concurrency = usize::from(if input.download {
        input.transfers
    } else {
        input.checkers
    });
    let results = stream::iter(objects)
        .map(|object| {
            let endpoint = &selection.endpoint;
            async move {
                let result: Result<String> = async {
                    let value = if config.is_bridge(endpoint) {
                        crate::bridge::hash(config, endpoint, &object, hash, input.download).await?
                    } else if input.download {
                        crate::listing::digest(config, endpoint, &object, hash).await?
                    } else {
                        crate::hashing::backend(config, endpoint, &object, hash)
                            .await?
                            .ok_or_else(|| anyhow::anyhow!("hash type not supported by backend"))?
                    };
                    encoded(&value, input.base64)
                }
                .await;
                (object.key, result)
            }
        })
        .buffer_unordered(concurrency);
    tokio::pin!(results);
    let mut errors = 0usize;
    while let Some((key, result)) = results.next().await {
        match result {
            Ok(digest) => {
                output
                    .write_all(format!("{digest:>width$}  {key}\n").as_bytes())
                    .await?
            }
            Err(error) => {
                errors += 1;
                eprintln!("{key}: {error:#}");
            }
        }
    }
    output.flush().await?;
    ensure!(errors == 0, "{errors} hash errors");
    Ok(())
}
