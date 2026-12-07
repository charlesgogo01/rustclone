//! Rclone-compatible ordered file/directory rules, resolved before job submission.
//! Glob translation and directory inference follow upstream fs/filter (MIT).
use crate::{model::Snapshot, storage};
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io::Read, path::PathBuf, sync::LazyLock};
use unicode_normalization::UnicodeNormalization;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Spec {
    pub rules: Vec<String>,
    pub files: Option<BTreeSet<String>>,
    pub min_size: Option<u64>,
    pub max_size: Option<u64>,
    pub max_depth: Option<u32>,
    pub ignore_case: bool,
    pub delete_excluded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mod_time_from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mod_time_to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_filter: Option<HashPartition>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HashPartition {
    pub k: u64,
    pub n: u64,
}
impl HashPartition {
    fn parse(value: &str) -> Result<Self> {
        let (k, n) = value.split_once('/').context("hash-filter requires K/N")?;
        let unsigned = |s: &str| -> Result<u64> {
            ensure!(
                !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()),
                "hash-filter requires unsigned decimal integers"
            );
            Ok(s.parse::<u64>()?)
        };
        let n = unsigned(n)?;
        ensure!(n > 0, "hash-filter N must be greater than zero");
        let k = if k == "@" {
            rand::random_range(0..n)
        } else {
            unsigned(k)? % n
        };
        Ok(Self { k, n })
    }
    fn includes(&self, path: &str) -> bool {
        // Go strings.ToLower uses simple Unicode casing. Rust full string
        // casing differs for dotted I and contextual sigma, so map scalars.
        let normalized: String = path
            .nfc()
            .flat_map(|c| {
                if c == '\u{0130}' {
                    'i'.to_lowercase()
                } else {
                    c.to_lowercase()
                }
            })
            .collect();
        let digest = Md5::digest(normalized.as_bytes());
        u64::from_le_bytes(digest[..8].try_into().unwrap()) % self.n == self.k
    }
}
impl Spec {
    pub fn advanced(&self) -> bool {
        self.mod_time_from.is_some() || self.mod_time_to.is_some() || self.hash_filter.is_some()
    }
    pub fn active(&self) -> bool {
        self != &Self::default()
    }
}

#[derive(Debug, Default, clap::Args)]
pub struct Args {
    #[arg(long, global = true)]
    include: Vec<String>,
    #[arg(long, global = true)]
    exclude: Vec<String>,
    #[arg(long, short = 'f', global = true, allow_hyphen_values = true)]
    filter: Vec<String>,
    #[arg(long, global = true)]
    include_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    exclude_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    filter_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    files_from: Vec<PathBuf>,
    #[arg(long, global = true)]
    files_from_raw: Vec<PathBuf>,
    #[arg(long, global = true)]
    files_from0: Vec<PathBuf>,
    #[arg(long, global = true)]
    min_size: Option<String>,
    #[arg(long, global = true)]
    max_size: Option<String>,
    #[arg(long, global = true, allow_hyphen_values = true)]
    max_depth: Option<i32>,
    #[arg(long, global = true)]
    ignore_case: bool,
    #[arg(long, global = true)]
    delete_excluded: bool,
    #[arg(long, global = true, allow_hyphen_values = true)]
    min_age: Option<String>,
    #[arg(long, global = true, allow_hyphen_values = true)]
    max_age: Option<String>,
    #[arg(long, global = true, allow_hyphen_values = true)]
    hash_filter: Option<String>,
}
impl Args {
    pub fn resolve(&self) -> Result<Spec> {
        let now = Utc::now();
        let mut spec = Spec {
            mod_time_from: self
                .max_age
                .as_deref()
                .map(|s| crate::filter_time::cutoff(s, now))
                .transpose()?
                .flatten()
                .map(|t| t.to_rfc3339()),
            mod_time_to: self
                .min_age
                .as_deref()
                .map(|s| crate::filter_time::cutoff(s, now))
                .transpose()?
                .flatten()
                .map(|t| t.to_rfc3339()),
            hash_filter: self
                .hash_filter
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(HashPartition::parse)
                .transpose()?,
            min_size: self.min_size.as_deref().map(size).transpose()?.flatten(),
            max_size: self.max_size.as_deref().map(size).transpose()?.flatten(),
            max_depth: self.max_depth.filter(|n| *n > 0).map(|n| n as u32),
            ignore_case: self.ignore_case,
            delete_excluded: self.delete_excluded,
            ..Default::default()
        };
        let implicit = !self.include.is_empty() || !self.include_from.is_empty();
        for pattern in &self.include {
            spec.rules.push(format!("+ {pattern}"));
        }
        for path in &self.include_from {
            for line in lines(path, false, false)? {
                spec.rules.push(format!("+ {line}"));
            }
        }
        for pattern in &self.exclude {
            spec.rules.push(format!("- {pattern}"));
        }
        for path in &self.exclude_from {
            for line in lines(path, false, false)? {
                spec.rules.push(format!("- {line}"));
            }
        }
        spec.rules.extend(self.filter.iter().cloned());
        for path in &self.filter_from {
            spec.rules.extend(lines(path, false, false)?);
        }
        if implicit {
            spec.rules.push("- /**".into());
        }
        let has_files = !self.files_from.is_empty()
            || !self.files_from_raw.is_empty()
            || !self.files_from0.is_empty();
        if has_files {
            ensure!(
                !Filter::new(spec.clone())?.requires_directory(),
                "files-from overrides other filters; use it without rule, size, age or hash filters"
            );
            let mut files = BTreeSet::new();
            for (paths, raw, nul) in [
                (&self.files_from, false, false),
                (&self.files_from_raw, true, false),
                (&self.files_from0, true, true),
            ] {
                for path in paths {
                    for name in lines(path, raw, nul)? {
                        let name = name.trim_matches('/');
                        storage::validate_key(name, true)?;
                        files.insert(name.into());
                    }
                }
            }
            spec.files = Some(files);
        }
        Filter::new(spec.clone())?;
        Ok(spec)
    }
}
fn lines(path: &std::path::Path, raw: bool, nul: bool) -> Result<Vec<String>> {
    let mut bytes = vec![];
    if path == std::path::Path::new("-") {
        std::io::stdin().read_to_end(&mut bytes)?;
    } else {
        bytes =
            std::fs::read(path).with_context(|| format!("read filter file {}", path.display()))?;
    }
    let text = String::from_utf8(bytes).context("native filters require UTF-8")?;
    let delimiter = if nul { '\0' } else { '\n' };
    Ok(text
        .split_terminator(delimiter)
        .filter_map(|line| {
            // ScanLines removes CR in CRLF even in --files-from-raw mode.
            let line = if !nul {
                line.strip_suffix('\r').unwrap_or(line)
            } else {
                line
            };
            let line = if raw { line } else { line.trim() };
            (raw || (!line.is_empty() && !line.starts_with(['#', ';']))).then(|| line.into())
        })
        .collect())
}
fn size(value: &str) -> Result<Option<u64>> {
    if value.eq_ignore_ascii_case("off") {
        return Ok(None);
    }
    let (number, power) = if let Some(number) = value
        .strip_suffix("iB")
        .or_else(|| value.strip_suffix("ib"))
    {
        let suffix = number.chars().last().context("invalid size suffix")?;
        (&number[..number.len() - suffix.len_utf8()], unit(suffix)?)
    } else if value.ends_with(['i', 'I']) {
        let base = &value[..value.len() - 1];
        let suffix = base.chars().last().context("invalid size suffix")?;
        (&base[..base.len() - suffix.len_utf8()], unit(suffix)?)
    } else if value.ends_with(['b', 'B']) {
        (&value[..value.len() - 1], 0)
    } else if value.ends_with(|c: char| c.is_ascii_digit() || c == '.') {
        (value, 1)
    } else {
        let suffix = value.chars().last().context("empty size")?;
        (&value[..value.len() - suffix.len_utf8()], unit(suffix)?)
    };
    let n = number.parse::<f64>()? * 1024f64.powi(power);
    ensure!(
        n.is_finite() && n >= 0. && n < i64::MAX as f64,
        "invalid or overflowing size"
    );
    Ok(Some(n as u64))
}
fn unit(c: char) -> Result<i32> {
    Ok(match c.to_ascii_lowercase() {
        'k' => 1,
        'm' => 2,
        'g' => 3,
        't' => 4,
        'p' => 5,
        'e' => 6,
        _ => bail!("invalid size suffix {c}"),
    })
}

#[derive(Debug, Clone)]
struct Rule {
    include: bool,
    expression: Regex,
}
#[derive(Debug, Clone, Default)]
pub struct Filter {
    spec: Spec,
    files: Vec<Rule>,
    dirs: Vec<Rule>,
    mod_time_from: Option<DateTime<Utc>>,
    mod_time_to: Option<DateTime<Utc>>,
}
impl Filter {
    pub fn new(mut spec: Spec) -> Result<Self> {
        spec.max_depth = spec.max_depth.filter(|n| *n > 0);
        if let Some(files) = &spec.files {
            for path in files {
                storage::validate_key(path, true)?;
            }
        }
        let parse = |value: &str| {
            DateTime::parse_from_rfc3339(value)
                .map(|t| t.with_timezone(&Utc))
                .context("invalid filter modification-time boundary")
        };
        let from = spec.mod_time_from.as_deref().map(parse).transpose()?;
        let to = spec.mod_time_to.as_deref().map(parse).transpose()?;
        ensure!(
            from.zip(to).is_none_or(|(a, b)| a <= b),
            "min-age cannot be larger than max-age"
        );
        if let Some(partition) = &spec.hash_filter {
            ensure!(
                partition.n > 0 && partition.k < partition.n,
                "invalid resolved hash partition"
            );
        }
        let mut result = Self {
            mod_time_from: from,
            mod_time_to: to,
            spec: spec.clone(),
            ..Default::default()
        };
        for rule in &spec.rules {
            if rule == "!" {
                result.files.clear();
                result.dirs.clear();
                continue;
            }
            let (include, pattern) = if let Some(p) = rule.strip_prefix("+ ") {
                (true, p)
            } else if let Some(p) = rule.strip_prefix("- ") {
                (false, p)
            } else {
                bail!("malformed filter rule {rule:?}")
            };
            result.add(include, pattern)?;
        }
        ensure!(
            spec.files.is_none()
                || (result.files.is_empty()
                    && result.dirs.is_empty()
                    && spec.min_size.is_none()
                    && spec.max_size.is_none()
                    && !spec.advanced()),
            "files-from cannot be combined with active rule, size, age or hash filters"
        );
        Ok(result)
    }
    pub fn spec(&self) -> &Spec {
        &self.spec
    }
    pub fn requires_directory(&self) -> bool {
        self.spec.files.is_some()
            || self.spec.min_size.is_some()
            || self.spec.max_size.is_some()
            || self.spec.advanced()
            || !self.files.is_empty()
            || !self.dirs.is_empty()
    }
    fn add(&mut self, include: bool, pattern: &str) -> Result<()> {
        let mut pattern = pattern.to_string();
        let mut directory = pattern.ends_with('/');
        let mut file = !directory;
        if directory && !include {
            pattern.push_str("**");
        }
        if pattern.contains("**") {
            directory = true;
            file = true;
        }
        let rule = Rule {
            include,
            expression: glob(&pattern, self.spec.ignore_case)?,
        };
        if file {
            self.files.push(rule.clone());
            if include || pattern == "*" {
                for dir in dir_globs(&pattern) {
                    if dir != "/" {
                        self.dirs.push(Rule {
                            include,
                            expression: glob(&dir, self.spec.ignore_case)?,
                        });
                    }
                }
            }
        }
        if directory {
            self.dirs.push(rule);
        }
        Ok(())
    }
    fn match_rules(rules: &[Rule], path: &str) -> bool {
        rules
            .iter()
            .find(|r| r.expression.is_match(path))
            .is_none_or(|r| r.include)
    }
    fn directory_one(&self, path: &str) -> bool {
        if let Some(files) = &self.spec.files {
            return files.iter().any(|f| f.starts_with(&format!("{path}/")));
        }
        Self::match_rules(&self.dirs, &format!("{path}/"))
    }
    fn ancestors(&self, path: &str) -> bool {
        path.match_indices('/')
            .all(|(i, _)| self.directory_one(&path[..i]))
    }
    pub fn directory(&self, path: &str) -> bool {
        self.within_depth(path) && self.ancestors(path) && self.directory_one(path)
    }
    pub fn object(&self, item: &Snapshot) -> Result<bool> {
        if !self.file(&item.key, item.size) {
            return Ok(false);
        }
        if self.mod_time_from.is_some() || self.mod_time_to.is_some() {
            let time = DateTime::parse_from_rfc3339(&item.modified)
                .context("object has an invalid modification time")?
                .with_timezone(&Utc);
            return Ok(self.mod_time_from.is_none_or(|from| time >= from)
                && self.mod_time_to.is_none_or(|to| time <= to));
        }
        Ok(true)
    }
    pub fn within_depth(&self, path: &str) -> bool {
        self.spec
            .max_depth
            .is_none_or(|n| path.split('/').count() <= n as usize)
    }
    pub fn file(&self, path: &str, size: u64) -> bool {
        if !self.within_depth(path) || !self.ancestors(path) {
            return false;
        }
        if let Some(files) = &self.spec.files {
            return files.contains(path);
        }
        self.spec
            .hash_filter
            .as_ref()
            .is_none_or(|partition| partition.includes(path))
            && self.spec.min_size.is_none_or(|n| size >= n)
            && self.spec.max_size.is_none_or(|n| size <= n)
            && Self::match_rules(&self.files, path)
    }
    pub(crate) fn remote(&self, path: &str) -> bool {
        if let Some(files) = &self.spec.files {
            return files.contains(path);
        }
        self.spec
            .hash_filter
            .as_ref()
            .is_none_or(|p| p.includes(path))
            && Self::match_rules(&self.files, path)
    }
}

fn dir_globs(pattern: &str) -> Vec<String> {
    static HARD: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(\{[^{}]*(\*\*|/)[^{}]*\})|\{\{|\}\}|\{[^{}]*\{").unwrap());
    static SLASHES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"/{2,}").unwrap());
    if HARD.is_match(pattern) {
        return vec!["/**".into()];
    }
    let mut pattern = SLASHES.replace_all(pattern, "/").to_string();
    let mut out = vec![];
    loop {
        let slash = pattern.rfind('/');
        let star = pattern.rfind("**");
        let (position, what) = match (slash, star) {
            (Some(i), Some(j)) if j > i => (j, "**"),
            (Some(i), _) => (i, ""),
            (None, Some(j)) => (j, "**"),
            (None, None) => {
                if out.is_empty() {
                    out.push("/**".into())
                }
                break;
            }
        };
        pattern.truncate(position);
        let next = format!("{pattern}{what}/");
        if out.last() != Some(&next) {
            out.push(next);
        }
    }
    out
}

/// Translate Rclone's rsync-style globs, including nested braces and {{RE2}} sections.
fn glob(pattern: &str, ignore_case: bool) -> Result<Regex> {
    let mut output = if ignore_case {
        "(?i)".to_string()
    } else {
        String::new()
    };
    let pattern = if let Some(p) = pattern.strip_prefix('/') {
        output.push('^');
        p
    } else {
        output.push_str("(^|/)");
        pattern
    };
    let (mut stars, mut braces, mut brackets) = (0, 0i32, 0i32);
    let (mut start, mut negated, mut escaped, mut raw, mut raw_end) =
        (false, false, false, false, false);
    let mut last = '\0';
    for c in pattern.chars() {
        let previous = last;
        last = c;
        if escaped {
            output.push(c);
            escaped = false;
            continue;
        }
        if raw_end {
            if c == '}' {
                output.pop();
                output.push_str("})");
                continue;
            } else {
                raw_end = false
            }
        }
        if raw {
            if c == '}' && previous == '}' {
                raw = false;
                raw_end = true;
                output.pop();
                output.push(')')
            } else {
                output.push(c)
            }
            continue;
        }
        if c != '*' {
            flush_stars(&mut output, &mut stars)?;
        }
        if brackets > 0 {
            if start && (c == '!' || c == '^') {
                start = false;
                negated = true;
                output.push_str("^/");
                continue;
            }
            ensure!(
                !(negated && c == ']'),
                "empty character class in {pattern:?}"
            );
            start = false;
            negated = false;
            output.push(c);
            if c == '[' {
                brackets += 1
            }
            if c == ']' {
                brackets -= 1
            }
            continue;
        }
        match c {
            '\\' => {
                output.push(c);
                escaped = true
            }
            '*' => stars += 1,
            '?' => output.push_str("[^/]"),
            '[' => {
                output.push(c);
                brackets += 1;
                start = true
            }
            ']' => bail!("mismatched ']' in {pattern:?}"),
            '{' => {
                if braces > 0 && previous == '{' {
                    raw = true;
                    braces -= 1
                } else {
                    braces += 1;
                    output.push('(')
                }
            }
            '}' => {
                ensure!(braces > 0, "mismatched braces in {pattern:?}");
                output.push(')');
                braces -= 1
            }
            ',' if braces > 0 => output.push('|'),
            '.' | '+' | '(' | ')' | '|' | '^' | '$' => {
                output.push('\\');
                output.push(c)
            }
            _ => output.push(c),
        }
    }
    flush_stars(&mut output, &mut stars)?;
    ensure!(
        brackets == 0 && braces == 0 && !raw,
        "unclosed bracket, brace or regex in {pattern:?}"
    );
    output.push('$');
    Regex::new(&re2_compatible(&output)?).with_context(|| format!("invalid glob {pattern:?}"))
}
// Go's shorthand classes and word boundaries are ASCII even in Unicode
// expressions. Rust's regex engine defaults those constructs to Unicode.
fn re2_compatible(expression: &str) -> Result<String> {
    let mut chars = expression.chars().peekable();
    let mut output = String::new();
    let mut brackets = 0;
    while let Some(c) = chars.next() {
        if c == '\\' {
            let Some(next) = chars.next() else {
                output.push(c);
                break;
            };
            match next {
                'd' => output.push_str("[0-9]"),
                'D' => output.push_str("[^0-9]"),
                'w' => output.push_str("[A-Za-z0-9_]"),
                'W' => output.push_str("[^A-Za-z0-9_]"),
                's' => output.push_str(r"[\t\n\x0C\r ]"),
                'S' => output.push_str(r"[^\t\n\x0C\r ]"),
                'b' | 'B' if brackets == 0 => {
                    output.push_str("(?-u:\\");
                    output.push(next);
                    output.push(')')
                }
                'Q' => {
                    let mut quoted = String::new();
                    while let Some(c) = chars.next() {
                        if c == '\\' && chars.peek() == Some(&'E') {
                            chars.next();
                            break;
                        }
                        quoted.push(c);
                    }
                    output.push_str(&regex::escape(&quoted));
                }
                _ => {
                    output.push('\\');
                    output.push(next)
                }
            }
            continue;
        }
        if brackets > 0 {
            ensure!(
                !(c == '-' && chars.peek() == Some(&'-')),
                "double hyphens in regex character classes are not supported"
            );
            if matches!(c, '&' | '|' | '~') {
                output.push('\\');
            }
        }
        if c == '[' {
            brackets += 1
        }
        if c == ']' {
            brackets -= 1
        }
        output.push(c);
    }
    Ok(output)
}
fn flush_stars(output: &mut String, stars: &mut u32) -> Result<()> {
    match *stars {
        0 => (),
        1 => output.push_str("[^/]*"),
        2 => output.push_str(".*"),
        _ => bail!("too many consecutive stars in glob"),
    };
    *stars = 0;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn syntax_and_directory_precedence() -> Result<()> {
        let f = Filter::new(Spec {
            rules: vec!["+ /dir/**/keep?.{txt,{jpg,png}}".into(), "- /dir/".into()],
            ..Default::default()
        })?;
        assert!(f.file("dir/sub/keep1.png", 12));
        assert!(!f.file("dir/sub/other.png", 12));
        assert!(glob("[!a]?", false)?.is_match("b1"));
        assert!(!glob("[!a]?", false)?.is_match("/1"));
        assert!(glob("{{[0-9]{2}}}.txt", false)?.is_match("12.txt"));
        for p in ["***", "[!]", "[", "{a,b", "{{a", "x]", "foo}", "[a--b]"] {
            assert!(glob(p, false).is_err(), "{p}");
        }
        assert_eq!(size("1")?, Some(1024));
        assert_eq!(size("1.5KiB")?, Some(1536));
        assert_eq!(size("1B")?, Some(1));
        assert_eq!(size("off")?, None);
        assert!(!glob(r"{{\d+}}", false)?.is_match("１２"));
        assert!(glob("[a&&b].txt", false)?.is_match("&.txt"));
        Ok(())
    }
}
