//! SUM expectations are frozen once by the planner, then executed without rereading the SUM.
use crate::{
    checking::{Category, Finding},
    engine, listing, manifest,
    model::*,
    queue::Queue,
    source,
    storage::Config,
};
use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use object_store::{GetOptions, path::Path};
use std::{
    io::{BufRead, Read, Seek, Write},
    sync::Arc,
};
use unicode_normalization::UnicodeNormalization;

pub(crate) fn normal(path: &str) -> String {
    path.nfc().collect()
}
pub(crate) fn parse_line(line: &[u8]) -> Result<Option<(String, String)>> {
    let line = normal(std::str::from_utf8(line).context("SUM file is not UTF-8")?);
    let Some(space) = line.find(' ') else {
        return Ok(None);
    };
    if space == 0
        || !matches!(line.as_bytes().get(space + 1), Some(b' ' | b'*'))
        || space + 2 == line.len()
    {
        return Ok(None);
    }
    Ok(Some((
        line[space + 2..].into(),
        line[..space].to_lowercase(),
    )))
}
/// Match bufio.Reader.ReadLine's 4096-byte fragments, including CR at a boundary.
struct Lines<R: Read> {
    reader: std::io::BufReader<R>,
    carry: bool,
}
impl<R: Read> Lines<R> {
    fn new(reader: R) -> Self {
        Self {
            reader: std::io::BufReader::with_capacity(4096, reader),
            carry: false,
        }
    }
    fn next(&mut self) -> std::io::Result<Option<Vec<u8>>> {
        let mut line = Vec::with_capacity(4096);
        if self.carry {
            line.push(b'\r');
            self.carry = false;
        }
        loop {
            let buffer = self.reader.fill_buf()?;
            if buffer.is_empty() {
                return Ok((!line.is_empty()).then_some(line));
            }
            let available = (4096 - line.len()).min(buffer.len());
            let end = buffer[..available].iter().position(|b| *b == b'\n');
            let n = end.map_or(available, |n| n + 1);
            line.extend_from_slice(&buffer[..n]);
            self.reader.consume(n);
            if end.is_some() {
                line.pop();
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                return Ok(Some(line));
            }
            if line.len() == 4096 {
                if line.last() == Some(&b'\r') {
                    line.pop();
                    self.carry = true;
                }
                return Ok(Some(line));
            }
        }
    }
}

pub(crate) async fn supported(
    config: &Config,
    endpoint: &Endpoint,
    algorithm: &str,
    download: bool,
) -> Result<()> {
    let hash = listing::Hash::parse(algorithm)?;
    if download || endpoint.remote.is_none() {
        return Ok(());
    }
    if config.is_bridge(endpoint) {
        let (_, hashes) = crate::bridge::comparison_capabilities(config, endpoint).await?;
        ensure!(
            hashes.iter().any(|h| h.replace('-', "") == hash.name()),
            "hash type is not supported by destination"
        );
    } else {
        ensure!(
            hash.name() == "md5" && crate::stored_hash::eligible(config, endpoint, true),
            "hash type is not supported by destination; use --download"
        );
    }
    Ok(())
}

async fn spool(config: &Config, selected: &source::Selection) -> Result<std::fs::File> {
    let key = selected
        .file
        .as_deref()
        .context("source is not a SUM file")?;
    let bridge = config.is_bridge(&selected.endpoint);
    let object = source::stat(config, &selected.endpoint, key, bridge)
        .await?
        .context("SUM file missing")?;
    let file = tempfile::tempfile()?;
    let mut writer = std::io::BufWriter::new(file);
    if bridge {
        crate::bridge::spool(config, &selected.endpoint, key, writer.get_ref()).await?;
    } else {
        let store = config.store(&selected.endpoint)?;
        let result = store
            .get_opts(
                &Path::parse(key)?,
                GetOptions {
                    if_match: object.etag.clone(),
                    version: object.version.clone(),
                    ..Default::default()
                },
            )
            .await?;
        engine::unchanged(&object, &result.meta)?;
        let mut stream = result.into_stream();
        while let Some(chunk) = stream.try_next().await? {
            writer.write_all(&chunk)?;
        }
    }
    writer.flush()?;
    let mut file = writer.into_inner().map_err(|e| e.into_error())?;
    ensure!(
        file.metadata()?.len() == object.size,
        "SUM length changed while reading"
    );
    let current = source::stat(config, &selected.endpoint, key, bridge)
        .await?
        .context("SUM file disappeared while reading")?;
    crate::comparison::unchanged(&object, &current)?;
    file.rewind()?;
    Ok(file)
}

pub async fn submit(
    queue: Arc<Queue>,
    config: Config,
    source_input: &str,
    destination: &str,
    mode: Mode,
) -> Result<manifest::Submitted> {
    ensure!(mode == Mode::Check, "SUM input requires check mode");
    let (header, selected, target) =
        engine::prepare(&config, source_input, destination, mode).await?;
    ensure!(selected.file.is_some(), "source is not a SUM file");
    let mut planning = queue.begin_planning(&config, header).await?;
    let result: Result<()> = async {
        let mut lines = Lines::new(spool(&config, &selected).await?);
        let mut rows = Vec::with_capacity(manifest::BATCH);
        let mut warnings = 0;
        while let Some(line) = lines.next()? {
            if line.is_empty() {
                continue;
            }
            if let Some(row) = parse_line(&line)? {
                rows.push(row);
            } else {
                warnings += 1;
                if warnings <= 3 {
                    eprintln!("improperly formatted SUM line");
                }
            }
            if rows.len() == manifest::BATCH {
                planning
                    .sum_rows(std::mem::replace(
                        &mut rows,
                        Vec::with_capacity(manifest::BATCH),
                    ))
                    .await?;
            }
        }
        if !rows.is_empty() {
            planning.sum_rows(rows).await?;
        }
        let mut listing =
            manifest::objects(&config, &target, config.is_bridge(&target.endpoint), true).await?;
        let mut batch = Vec::with_capacity(manifest::BATCH);
        while let Some(object) = listing.try_next().await? {
            if config.filter.object(&object)? {
                batch.push(object);
            }
            if batch.len() == manifest::BATCH {
                planning
                    .sum_targets(std::mem::replace(
                        &mut batch,
                        Vec::with_capacity(manifest::BATCH),
                    ))
                    .await?;
            }
        }
        if !batch.is_empty() {
            planning.sum_targets(batch).await?;
        }
        planning.sum_missing(config.filter.clone()).await?;
        Ok(())
    }
    .await;
    if let Err(error) = result {
        planning.abort().await?;
        return Err(error);
    }
    planning.finish().await
}
pub async fn plan(config: &Config, source: &str, destination: &str, mode: Mode) -> Result<Plan> {
    let directory = tempfile::tempdir()?;
    let queue = Arc::new(Queue::open(&directory.path().join("plan.db"), 1000, 1)?);
    let submitted = submit(queue.clone(), config.clone(), source, destination, mode).await?;
    queue.materialize(&submitted.job_id)
}

pub(crate) async fn execute(config: &Config, task: &Task) -> Result<()> {
    let spec = task
        .transfer
        .check
        .as_ref()
        .context("missing SUM check options")?;
    let algorithm =
        listing::Hash::parse(spec.checkfile.as_deref().context("missing SUM algorithm")?)?;
    if task.action == Action::SumMissing && !task.sum_refresh {
        return Err(Finding(
            Category::MissingOnDst,
            "file from SUM is missing on destination".into(),
        )
        .into());
    }
    if task.action == Action::CheckExtra {
        return Err(Finding(Category::MissingOnSrc, "sum not found".into()).into());
    }
    ensure!(
        matches!(task.action, Action::SumCheck | Action::SumMissing),
        "invalid SUM task action"
    );
    if task.action == Action::SumMissing
        && crate::storage::validate_key(&task.object.key, false).is_err()
    {
        return Err(Finding(
            Category::MissingOnDst,
            "file from SUM is missing on destination".into(),
        )
        .into());
    }
    let expected = task
        .expected_sum
        .as_ref()
        .context("SUM expectation missing")?;
    let bridge = config.is_bridge(&task.destination);
    let object = source::stat(config, &task.destination, &task.object.key, bridge)
        .await?
        .ok_or_else(|| {
            Finding(
                if task.action == Action::SumMissing {
                    Category::MissingOnDst
                } else {
                    Category::Error
                },
                "SUM destination missing".into(),
            )
        })?;
    if task.action == Action::SumCheck && !task.sum_refresh {
        crate::comparison::unchanged(&task.object, &object)?;
    }
    let hash = if bridge {
        let value =
            crate::bridge::hash(config, &task.destination, &object, algorithm, spec.download)
                .await?;
        (!value.is_empty()).then_some(value)
    } else if spec.download || task.destination.remote.is_none() {
        Some(listing::digest(config, &task.destination, &object, algorithm).await?)
    } else {
        crate::stored_hash::read(config, &task.destination, &object, true).await?
    };
    if expected.is_empty() {
        return Err(Finding(
            Category::Error,
            "duplicate file after filename normalization".into(),
        )
        .into());
    }
    if hash.is_some_and(|h| &h != expected) {
        return Err(Finding(Category::Differ, "files differ from SUM".into()).into());
    }
    let current = source::stat(config, &task.destination, &task.object.key, bridge)
        .await?
        .context("SUM destination disappeared")?;
    crate::comparison::unchanged(&object, &current)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sum_format_and_unicode_first_key_are_preserved() -> Result<()> {
        for (input, key, digest) in [
            ("ABC  file ", "file ", "abc"),
            ("ABC * file", " file", "abc"),
            ("not-hex  e\u{301}", "é", "not-hex"),
            ("\u{feff}ABC  file", "file", "\u{feff}abc"),
        ] {
            assert_eq!(
                parse_line(input.as_bytes())?,
                Some((key.into(), digest.into()))
            );
        }
        for input in ["", "ABC file", " ABC  file", "ABC  ", "# comment"] {
            assert!(parse_line(input.as_bytes())?.is_none());
        }
        Ok(())
    }
    #[test]
    fn go_line_fragments_preserve_crlf_and_unterminated_carriage_returns() -> Result<()> {
        let bytes = [vec![b'a'; 4095], b"\r\nlast\r".to_vec()].concat();
        let mut lines = Lines::new(bytes.as_slice());
        assert_eq!(lines.next()?.unwrap(), vec![b'a'; 4095]);
        assert_eq!(lines.next()?.unwrap(), b"");
        assert_eq!(lines.next()?.unwrap(), b"last\r");
        assert!(lines.next()?.is_none());
        Ok(())
    }
}
