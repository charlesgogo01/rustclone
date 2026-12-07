//! Parse Rclone ages once into absolute UTC bounds before a plan is submitted.
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local, NaiveDate, NaiveDateTime, TimeDelta, TimeZone, Utc};

pub(crate) fn cutoff(value: &str, now: DateTime<Utc>) -> Result<Option<DateTime<Utc>>> {
    if value == "off" {
        return Ok(None);
    }
    if let Ok(duration) = duration(value) {
        return now
            .checked_sub_signed(TimeDelta::nanoseconds(duration))
            .map(Some)
            .context("age cutoff is out of range");
    }
    if let Ok(date) = DateTime::parse_from_rfc3339(value) {
        return Ok(Some(date.with_timezone(&Utc)));
    }
    for format in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(date) = NaiveDateTime::parse_from_str(value, format) {
            return local(date).map(Some);
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return local(date.and_hms_opt(0, 0, 0).unwrap()).map(Some);
    }
    bail!("invalid age duration or date")
}
fn local(date: NaiveDateTime) -> Result<DateTime<Utc>> {
    // Offset-free dates follow the process timezone, as in upstream Rclone.
    Local
        .from_local_datetime(&date)
        .earliest()
        .map(|time| time.with_timezone(&Utc))
        .context("age date does not exist in the local timezone")
}
fn nanos(number: &str, multiplier: f64) -> Result<i64> {
    let value = number.parse::<f64>()? * multiplier;
    ensure!(
        value.is_finite() && value.abs() < 9_223_372_036_854_775_808.,
        "age duration overflows signed nanoseconds"
    );
    Ok(value as i64)
}
fn unit(unit: &str) -> Option<f64> {
    Some(match unit {
        "ns" => 1.,
        "us" | "µs" | "μs" => 1_000.,
        "ms" => 1_000_000.,
        "s" => 1_000_000_000.,
        "m" => 60_000_000_000.,
        "h" => 3_600_000_000_000.,
        "d" => 86_400_000_000_000.,
        "w" => 604_800_000_000_000.,
        "M" => 2_592_000_000_000_000.,
        "y" => 31_536_000_000_000_000.,
        _ => return None,
    })
}
fn duration(value: &str) -> Result<i64> {
    // Upstream tries Go time durations, extended scalar suffixes, then a
    // compound sequence. Scalar floats include scientific notation.
    if let Ok(result) = nanos(value, 1_000_000_000.) {
        return Ok(result);
    }
    for suffix in ["d", "w", "M", "y"] {
        if let Some(number) = value.strip_suffix(suffix)
            && let Ok(result) = nanos(number, unit(suffix).unwrap())
        {
            return Ok(result);
        }
    }
    let (sign, mut input) = if let Some(rest) = value.strip_prefix('-') {
        (-1., rest)
    } else {
        (1., value.strip_prefix('+').unwrap_or(value))
    };
    ensure!(!input.is_empty(), "empty duration");
    let mut total = 0.;
    while !input.is_empty() {
        let end = input
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .context("compound durations require units")?;
        let number = &input[..end];
        let remaining = &input[end..];
        let end = remaining
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(remaining.len());
        let multiplier = unit(&remaining[..end]).context("invalid duration unit")?;
        let amount = number.parse::<f64>()? * multiplier;
        total += amount.trunc();
        input = &remaining[end..];
    }
    ensure!(
        total.is_finite() && total < 9_223_372_036_854_775_808.,
        "age duration overflows signed nanoseconds"
    );
    Ok((sign * total) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn durations_dates_and_signed_overflow() -> Result<()> {
        let now = DateTime::parse_from_rfc3339("2026-01-02T12:00:00Z")?.with_timezone(&Utc);
        for (value, expected) in [
            ("1d12h", 129600000000000),
            ("1.5d", 129600000000000),
            ("1e3", 1000000000000),
            (".5s", 500000000),
            ("1µs", 1000),
            ("1μs", 1000),
            ("+1m30s", 90000000000),
            ("-1w", -604800000000000),
            ("1M", 2592000000000000),
            ("1y", 31536000000000000),
            ("-0", 0),
            ("0", 0),
            ("1h0.5ns", 3600000000000),
        ] {
            assert_eq!(duration(value)?, expected, "{value}");
        }
        assert_eq!(cutoff("off", now)?, None);
        assert_eq!(
            cutoff("1d12h", now)?,
            Some(DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")?.with_timezone(&Utc))
        );
        assert_eq!(
            cutoff("2026-01-01T09:00:00+09:00", now)?,
            cutoff("1d12h", now)?
        );
        for bad in [
            "OFF",
            "NaN",
            "inf",
            "+Inf",
            "1e99",
            "1e99d",
            "1d-2h",
            "1d2",
            "1D",
            "1H",
            "1h 2m",
            "",
            "-",
            "1.2.3s",
            "2026-02-31",
        ] {
            assert!(cutoff(bad, now).is_err(), "{bad}");
        }
        Ok(())
    }
}
