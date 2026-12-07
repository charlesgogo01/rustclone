//! Frozen transfer selection. Weak size comparisons never masquerade as SHA proofs.
use crate::{
    model::*,
    source,
    storage::{self, Config},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, clap::Args)]
#[serde(default, deny_unknown_fields)]
pub struct Spec {
    #[arg(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_jobs: Option<crate::filecopy::Schedule>,
    #[arg(skip)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub obs: bool,
    /// Algorithms introduced after the original three SUM hash types.
    #[arg(skip)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub extended_hashes: bool,
    /// Versioned default Equal behavior; old tasks retain full-download comparisons.
    #[arg(skip)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub native_default: bool,
    /// Absent on legacy check tasks, which retain their original download behavior.
    #[arg(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check: Option<crate::checking::Spec>,
    #[arg(skip)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub cloud_hashes: bool,
    /// Versioned checksum behavior; absent on durable tasks from v0.17 and older.
    #[arg(skip)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stored_hashes: bool,
    #[arg(long, short='c', global=true,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false,overrides_with="checksum",value_parser=parse_flag)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub checksum: bool,
    #[arg(long, global=true, allow_hyphen_values=true,overrides_with="modify_window",value_parser=parse_window)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modify_window: Option<i64>,
    #[arg(long, short='u', global=true,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false,overrides_with="update",value_parser=parse_flag)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub update: bool,
    /// Coordinator-resolved precision and common-hash capability, frozen with tasks.
    #[arg(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_comparison: Option<UpdateComparison>,
    #[arg(long, global=true,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[arg(overrides_with="ignore_existing",value_parser=parse_flag)]
    pub ignore_existing: bool,
    #[arg(long, global=true,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[arg(short = 'I')]
    #[arg(overrides_with="ignore_times",value_parser=parse_flag)]
    pub ignore_times: bool,
    #[arg(long, global=true,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[arg(overrides_with="size_only",value_parser=parse_flag)]
    pub size_only: bool,
}
fn parse_window(value: &str) -> std::result::Result<i64, String> {
    go_duration(value)
        .unwrap_or(Err(()))
        .map_err(|_| "invalid modification window duration".into())
}
// This flag uses Go time.Duration (unlike the extended age-filter parser).
// Integer components stay exact through signed nanosecond limits; fractional
// mantissas follow Go time.ParseDuration rounding. See THIRD_PARTY_NOTICES.md.
fn go_duration(value: &str) -> Option<std::result::Result<i64, ()>> {
    let (negative, mut rest) = if let Some(s) = value.strip_prefix('-') {
        (true, s)
    } else {
        (false, value.strip_prefix('+').unwrap_or(value))
    };
    if rest == "0" {
        return Some(Ok(0));
    }
    let mut total = 0u128;
    let mut any = false;
    while !rest.is_empty() {
        let end = rest.find(|c: char| !c.is_ascii_digit() && c != '.')?;
        let number = &rest[..end];
        let tail = &rest[end..];
        let unit_end = tail
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(tail.len());
        let factor = match &tail[..unit_end] {
            "ns" => 1u128,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty() && fraction.is_empty() || fraction.contains('.') {
            return None;
        }
        let integral = if whole.is_empty() {
            0
        } else {
            match whole.parse::<u128>() {
                Ok(v) => v,
                Err(_) => return Some(Err(())),
            }
        };
        // Match Go leadingFraction's bounded mantissa and rounding, including
        // unusually long fractions close to a nanosecond boundary.
        let mut numerator = 0u128;
        let mut scale = 1f64;
        let mut overflow = false;
        for digit in fraction.bytes() {
            if !digit.is_ascii_digit() {
                return None;
            }
            if overflow {
                continue;
            }
            let next = numerator * 10 + u128::from(digit - b'0');
            if numerator > (i64::MAX as u128) / 10 || next > (1u128 << 63) {
                overflow = true;
                continue;
            }
            numerator = next;
            scale *= 10.;
        }
        let fractional = (numerator as f64 * (factor as f64 / scale)) as u128;
        let part = integral
            .checked_mul(factor)
            .and_then(|v| v.checked_add(fractional));
        total = match part.and_then(|v| total.checked_add(v)) {
            Some(v) => v,
            None => return Some(Err(())),
        };
        if total > i64::MAX as u128 + u128::from(negative) {
            return Some(Err(()));
        }
        rest = &tail[unit_end..];
        any = true;
    }
    if !any {
        return None;
    }
    Some(Ok(if negative {
        (-(total as i128)) as i64
    } else {
        total as i64
    }))
}
pub fn parse_flag(value: &str) -> std::result::Result<bool, String> {
    match value {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err("invalid boolean flag value".into()),
    }
}
impl Spec {
    pub fn active(&self) -> bool {
        self.file_jobs.is_some()
            || self.obs
            || self.native_default
            || self.extended_hashes
            || self.check.is_some()
            || self.ignore_existing
            || self.ignore_times
            || self.size_only
            || self.update
            || self.extended()
    }
    pub fn extended(&self) -> bool {
        self.checksum || self.modify_window.is_some()
    }
    pub(crate) fn force_data(&self) -> bool {
        self.native_default
            || self.ignore_times
            || (self.update || self.modify_window.is_some())
                && !self.checksum
                && !self.size_only
                && self
                    .update_comparison
                    .as_ref()
                    .is_some_and(|s| !s.common_hash)
    }
    pub fn inactive(&self) -> bool {
        !self.active()
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpdateComparison {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub time_unavailable: bool,
    pub window_ns: u64,
    pub common_hash: bool,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    #[default]
    SizeOnly,
    UpdateNewer,
    UpdateSameTime,
    ChecksumNoHash,
    WindowMatch,
    TimeUnavailable,
    HashMatch,
    HashUnavailable,
    DefaultTime,
    DefaultUnsupported,
    DefaultHash,
}
impl Reason {
    fn is_size_only(&self) -> bool {
        *self == Self::SizeOnly
    }
}
fn difference(source: &Snapshot, destination: &Snapshot) -> Result<i128> {
    fn nanos(s: &str) -> Result<i128> {
        let t = chrono::DateTime::parse_from_rfc3339(s)?;
        Ok(i128::from(t.timestamp()) * 1_000_000_000 + i128::from(t.timestamp_subsec_nanos()))
    }
    Ok(nanos(&destination.modified)? - nanos(&source.modified)?)
}
impl Spec {
    pub(crate) async fn resolved(
        &self,
        config: &Config,
        source: &Endpoint,
        destination: &Endpoint,
    ) -> Result<Self> {
        if let Some(schedule) = &self.file_jobs {
            schedule.validate()?;
            ensure!(
                source.remote.is_none() && destination.remote.is_none() && self.check.is_none(),
                "filecopy policies require filesystem copy endpoints"
            );
        }
        ensure!(
            !self.native_default
                || (!self.checksum
                    && !self.update
                    && !self.size_only
                    && !self.ignore_existing
                    && !self.ignore_times
                    && self.modify_window.is_none()
                    && self.check.is_none()),
            "default comparison marker conflicts with explicit options"
        );
        ensure!(
            !self.stored_hashes || self.checksum,
            "stored hashes require checksum policy"
        );
        ensure!(
            !self.cloud_hashes || self.stored_hashes && self.checksum,
            "cloud hashes require stored checksum semantics"
        );
        let extended = self
            .check
            .as_ref()
            .and_then(|c| c.checkfile.as_deref())
            .map(crate::listing::Hash::parse)
            .transpose()?
            .is_some_and(crate::listing::Hash::extended);
        ensure!(
            self.extended_hashes == extended,
            "extended SUM algorithms require their versioned policy marker"
        );
        ensure!(
            self.obs
                == (crate::obs::uses(config, source)? || crate::obs::uses(config, destination)?),
            "OBS endpoints require their versioned transfer policy marker"
        );
        let mut resolved = self.clone();
        if let Some(check) = &self.check {
            resolved.check = Some(check.resolved(config, source, destination).await?);
        }
        if self.native_default || self.update || self.extended() {
            let (mut source_precision, source_hashes) = capabilities(config, source).await?;
            let (mut destination_precision, destination_hashes) =
                capabilities(config, destination).await?;
            if self.native_default {
                source_precision =
                    crate::modtime::precision(config, source, source_precision).await?;
                destination_precision =
                    crate::modtime::precision(config, destination, destination_precision).await?;
            }
            resolved.update_comparison = Some(UpdateComparison {
                time_unavailable: (self.native_default || self.extended())
                    && (source_precision == 3_153_600_000_000_000_000
                        || destination_precision == 3_153_600_000_000_000_000),
                window_ns: if source_precision == 3_153_600_000_000_000_000
                    || destination_precision == 3_153_600_000_000_000_000
                {
                    1_000_000_000
                } else {
                    source_precision
                        .max(destination_precision)
                        .max(self.modify_window.unwrap_or(1).max(1) as u64)
                },
                common_hash: source_hashes.iter().any(|h| destination_hashes.contains(h)),
            });
        }
        Ok(resolved)
    }
    pub(crate) fn update_settings(&self) -> Result<&UpdateComparison> {
        let settings = self
            .update_comparison
            .as_ref()
            .context("update comparison was not resolved during planning")?;
        ensure!(
            settings.window_ns > 0 && settings.window_ns <= i64::MAX as u64,
            "invalid update comparison precision"
        );
        Ok(settings)
    }
}
async fn capabilities(config: &Config, endpoint: &Endpoint) -> Result<(u64, Vec<String>)> {
    let Some(name) = &endpoint.remote else {
        return Ok((1, vec!["md5".into(), "sha1".into(), "sha256".into()]));
    };
    if let Some((_, base)) = crate::crypt::definition(config, name)? {
        let (precision, _) = Box::pin(capabilities(config, &base)).await?;
        return Ok((precision, vec![]));
    }
    if config.is_bridge(endpoint) {
        return crate::bridge::comparison_capabilities(config, endpoint).await;
    }
    Ok(match config.service(name) {
        Some(
            crate::native::ServiceConfig::Ftp { .. } | crate::native::ServiceConfig::Sftp { .. },
        ) => (1_000_000_000, vec![]),
        Some(crate::native::ServiceConfig::Webdav { .. }) => (3_153_600_000_000_000_000, vec![]),
        _ => (1, vec!["md5".into()]),
    })
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_times: Option<crate::default_compare::Times>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<crate::stored_hash::Proof>,
    #[serde(default, skip_serializing_if = "Reason::is_size_only")]
    pub reason: Reason,
    pub destination: Snapshot,
}
impl Receipt {
    pub fn validate(&self, task: &Task) -> Result<()> {
        if task.transfer.native_default {
            return crate::default_compare::validate(self, task);
        }
        ensure!(
            self.default_times.is_none(),
            "default time record on legacy task"
        );
        ensure!(
            !task.transfer.ignore_existing && !task.transfer.ignore_times,
            "comparison receipt conflicts with effective transfer policy"
        );
        ensure!(
            self.destination.key == task.target_key(),
            "comparison receipt target differs from planned object"
        );
        if matches!(self.reason, Reason::HashMatch | Reason::HashUnavailable) {
            ensure!(
                task.transfer.stored_hashes
                    && task.transfer.checksum
                    && self.destination.size == task.object.size,
                "stored-hash receipt does not match planned checksum policy"
            );
            ensure!(
                task.transfer.update_settings()?.common_hash
                    && reason_for(&task.transfer, &task.object, &self.destination)?.is_none(),
                "stored hash cannot override a higher priority comparison"
            );
            let hash = self.hash.as_ref().context("missing stored hash proof")?;
            ensure!(
                !hash.bridge,
                "legacy checksum record cannot expand bridge scope"
            );
            ensure!(
                hash.cloud == task.transfer.cloud_hashes,
                "hash record semantics differ from task policy"
            );
            hash.validate(&self.reason)?;
        } else {
            ensure!(
                self.hash.is_none(),
                "hash proof supplied for metadata-only comparison"
            );
            ensure!(
                reason_for(&task.transfer, &task.object, &self.destination)?
                    == Some(self.reason.clone()),
                "comparison receipt does not match the planned effective policy"
            );
        }
        storage::validate_key(&self.destination.key, false)?;
        chrono::DateTime::parse_from_rfc3339(&self.destination.modified)?;
        Ok(())
    }
}
#[derive(Debug, Clone, Default)]
pub struct Outcome {
    pub check_result: Option<crate::checking::Observation>,
    pub receipt: Option<CopyReceipt>,
    pub comparison_receipt: Option<Receipt>,
    pub skipped: bool,
}
impl Outcome {
    pub fn verified(receipt: CopyReceipt) -> Self {
        Self {
            receipt: Some(receipt),
            ..Default::default()
        }
    }
    pub(crate) fn from_receipt(receipt: Option<CopyReceipt>) -> Self {
        Self {
            receipt,
            ..Default::default()
        }
    }
    pub fn skipped() -> Self {
        Self {
            skipped: true,
            ..Default::default()
        }
    }
}
pub(crate) fn unchanged(expected: &Snapshot, actual: &Snapshot) -> Result<()> {
    ensure!(
        expected.size == actual.size
            && expected.modified == actual.modified
            && expected.etag == actual.etag
            && expected
                .version
                .as_ref()
                .is_none_or(|v| actual.version.as_ref() == Some(v)),
        "comparison source or destination changed since planning: {}",
        expected.key
    );
    Ok(())
}
pub(crate) enum Decision {
    Continue,
    Force,
    Skip(Box<Outcome>),
}
impl Decision {
    fn skip(outcome: Outcome) -> Self {
        Self::Skip(Box::new(outcome))
    }
}
pub(crate) async fn decide(config: &Config, task: &Task) -> Result<Decision> {
    if task.action == Action::Copy && task.transfer.native_default {
        return crate::default_compare::decide(config, task).await;
    }
    let via_bridge = config.is_bridge(&task.source) || config.is_bridge(&task.destination);
    if task.action == Action::Check && task.transfer.size_only {
        let actual = source::stat(config, &task.source, &task.object.key, via_bridge)
            .await?
            .context("check source disappeared")?;
        unchanged(&task.object, &actual)?;
        let destination = source::stat(config, &task.destination, task.target_key(), via_bridge)
            .await?
            .context("check destination missing")?;
        ensure!(
            actual.size == destination.size,
            "size mismatch: {}",
            task.object.key
        );
        return Ok(Decision::skip(Outcome::default()));
    }
    if task.action != Action::Copy
        || task.transfer.ignore_times && !task.transfer.ignore_existing
        || !(task.transfer.ignore_existing
            || task.transfer.size_only
            || task.transfer.update
            || task.transfer.extended())
    {
        return Ok(Decision::Continue);
    }
    let Some(mut destination) =
        source::stat(config, &task.destination, task.target_key(), via_bridge).await?
    else {
        return Ok(Decision::Continue);
    };
    if task.transfer.ignore_existing {
        return Ok(Decision::skip(Outcome::skipped()));
    }
    let reason = reason_for(&task.transfer, &task.object, &destination)?;
    if let Some(reason) = reason {
        let current = source::stat(config, &task.source, &task.object.key, via_bridge)
            .await?
            .context("comparison source disappeared")?;
        unchanged(&task.object, &current)?;
        destination.key = task.target_key().into();
        let receipt = Receipt {
            default_times: None,
            hash: None,
            reason,
            destination,
        };
        receipt.validate(task)?;
        return Ok(Decision::skip(Outcome {
            comparison_receipt: Some(receipt),
            skipped: true,
            ..Default::default()
        }));
    }
    if task.transfer.stored_hashes
        && task.transfer.checksum
        && destination.size == task.object.size
        && task.transfer.update_settings()?.common_hash
        && crate::stored_hash::eligible(config, &task.source, task.transfer.cloud_hashes)
        && crate::stored_hash::eligible(config, &task.destination, task.transfer.cloud_hashes)
    {
        let hash = crate::stored_hash::Proof::read(config, task, &destination).await?;
        if let Some(reason) = hash.reason() {
            destination.key = task.target_key().into();
            let receipt = Receipt {
                default_times: None,
                reason,
                hash: Some(hash),
                destination,
            };
            receipt.validate(task)?;
            return Ok(Decision::skip(Outcome {
                comparison_receipt: Some(receipt),
                skipped: true,
                ..Default::default()
            }));
        }
        return Ok(Decision::Force);
    }
    Ok(Decision::Continue)
}

/// Local update copies preserve the source timestamp, including hash-equal older targets.
pub(crate) fn preserve_local_time(task: &Task, copied: bool) -> Result<()> {
    if !(task.transfer.update || task.transfer.extended())
        || task.destination.remote.is_some()
        || task.transfer.checksum && !copied
    {
        return Ok(());
    }
    storage::validate_local_key(&task.destination, task.target_key())?;
    let modified = chrono::DateTime::parse_from_rfc3339(&task.object.modified)?;
    let path = std::path::Path::new(&task.destination.root).join(task.target_key());
    std::fs::File::open(path)?
        .set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::from(modified)))?;
    Ok(())
}

/// One decision function also validates durable weak receipts after restart.
fn reason_for(spec: &Spec, source: &Snapshot, target: &Snapshot) -> Result<Option<Reason>> {
    if spec.ignore_existing || spec.ignore_times {
        return Ok(None);
    }
    let equal_size = source.size == target.size;
    if spec.update {
        let settings = spec.update_settings()?;
        let delta = difference(source, target)?;
        let window = i128::from(settings.window_ns);
        if delta >= window {
            return Ok(Some(Reason::UpdateNewer));
        }
        if delta > -window {
            return Ok(if !spec.checksum && equal_size {
                Some(Reason::UpdateSameTime)
            } else if spec.checksum && !settings.common_hash && equal_size {
                Some(Reason::ChecksumNoHash)
            } else {
                None
            });
        }
    }
    if spec.size_only && equal_size {
        return Ok(Some(Reason::SizeOnly));
    }
    if spec.checksum {
        return Ok(
            (equal_size && !spec.update_settings()?.common_hash).then_some(Reason::ChecksumNoHash)
        );
    }
    if !spec.update && spec.modify_window.is_some() && equal_size {
        if spec.update_settings()?.time_unavailable {
            return Ok(Some(Reason::TimeUnavailable));
        }
        let window = i128::from(spec.update_settings()?.window_ns);
        let delta = difference(source, target)?;
        if delta > -window && delta < window {
            return Ok(Some(Reason::WindowMatch));
        }
    }
    Ok(None)
}
