//! Deterministic scheduling primitives for the Guerite migration.
//!
//! This crate deliberately accepts timestamps, timezone names, schedule entries,
//! and settings primitives rather than Docker objects, a wall clock, or global state.

use std::cmp::Ordering;
use std::fmt;

use chrono::{DateTime, LocalResult, TimeZone, Utc};
use chrono_tz::Tz;
use croner::parser::{CronParser, Seconds, Year};
use serde::{Deserialize, Serialize};

/// One absolute instant plus the IANA timezone in which Guerite evaluates schedules.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Clock {
    pub unix_seconds: i64,
    pub timezone: String,
}

impl Clock {
    pub fn new(unix_seconds: i64, timezone: impl Into<String>) -> Self {
        Self {
            unix_seconds,
            timezone: timezone.into(),
        }
    }

    pub fn in_timezone(&self) -> Result<ZonedClock, ScheduleError> {
        let timezone: Tz = self
            .timezone
            .parse()
            .map_err(|_| ScheduleError::InvalidTimezone(self.timezone.clone()))?;
        let instant = Utc
            .timestamp_opt(self.unix_seconds, 0)
            .single()
            .ok_or(ScheduleError::TimestampOutOfRange(self.unix_seconds))?;
        Ok(ZonedClock::from_datetime(
            instant.with_timezone(&timezone),
            self.timezone.clone(),
            false,
        ))
    }

    /// Python's `now_tz` falls back to UTC for an invalid timezone name.
    pub fn in_timezone_or_utc(&self) -> Result<ZonedClock, ScheduleError> {
        match self.in_timezone() {
            Ok(value) => Ok(value),
            Err(ScheduleError::InvalidTimezone(_)) => {
                let instant = Utc
                    .timestamp_opt(self.unix_seconds, 0)
                    .single()
                    .ok_or(ScheduleError::TimestampOutOfRange(self.unix_seconds))?;
                Ok(ZonedClock::from_datetime(
                    instant.with_timezone(&chrono_tz::UTC),
                    self.timezone.clone(),
                    true,
                ))
            }
            Err(error) => Err(error),
        }
    }
}

/// A zoned representation with enough metadata to make fallback observable.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ZonedClock {
    pub requested_timezone: String,
    pub timezone: String,
    pub fell_back_to_utc: bool,
    pub unix_seconds: i64,
    pub iso8601: String,
}

impl ZonedClock {
    fn from_datetime(
        value: DateTime<Tz>,
        requested_timezone: String,
        fell_back_to_utc: bool,
    ) -> Self {
        Self {
            timezone: value.timezone().to_string(),
            requested_timezone,
            fell_back_to_utc,
            unix_seconds: value.timestamp(),
            iso8601: value.to_rfc3339(),
        }
    }
}

/// A Docker-independent schedule item. `label` is retained in outputs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScheduleEntry {
    pub name: String,
    pub label: String,
    pub expression: String,
}

/// The minimum settings needed by this library.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScheduleSettings {
    pub default_wakeup_seconds: i64,
    pub summary_limit: usize,
}

impl Default for ScheduleSettings {
    fn default() -> Self {
        Self {
            default_wakeup_seconds: 300,
            summary_limit: 10,
        }
    }
}

/// Result corresponding to `next_wakeup` while preserving source ordering on ties.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Wakeup {
    pub clock: ZonedClock,
    pub name: Option<String>,
    pub label: Option<String>,
}

/// One summary event after timezone conversion and formatting.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SummaryItem {
    pub rendered: String,
    pub clock: ZonedClock,
    pub name: String,
    pub label: String,
}

/// Persistent state used by `_prune_due`/`next_prune_time` in the Python source.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PruneState {
    /// Epoch-like key made from wall-clock components; fold is intentionally ignored.
    pub last_tick_wall_seconds: Option<i64>,
    pub invalid: bool,
}

/// Neutral decision from the prune policy.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PruneDue {
    pub due: bool,
    pub invalid: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ScheduleError {
    InvalidTimezone(String),
    InvalidCron(String),
    TimestampOutOfRange(i64),
    ArithmeticOverflow,
}

impl fmt::Display for ScheduleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTimezone(value) => write!(formatter, "invalid timezone: {value}"),
            Self::InvalidCron(value) => write!(formatter, "invalid cron expression: {value}"),
            Self::TimestampOutOfRange(value) => {
                write!(formatter, "timestamp out of range: {value}")
            }
            Self::ArithmeticOverflow => formatter.write_str("schedule arithmetic overflow"),
        }
    }
}

impl std::error::Error for ScheduleError {}

/// Convert croniter's `minute hour day month weekday [second [year]]` order into croner's
/// `second minute hour day month weekday year` order. `match_mode` gives five-field expressions
/// wildcard seconds because `croniter.match` matches the whole selected minute.
fn parse(expression: &str, match_mode: bool) -> Result<croner::Cron, ScheduleError> {
    let fields: Vec<_> = expression.split_whitespace().collect();
    let default_seconds = if match_mode { "*" } else { "0" };
    let invalid = || ScheduleError::InvalidCron(expression.to_string());
    let translated = if fields.len() == 1 && fields[0].starts_with('@') {
        let (minute, hour, day, month, weekday) = match fields[0].to_ascii_lowercase().as_str() {
            "@hourly" => ("0", "*", "*", "*", "*"),
            "@daily" | "@midnight" => ("0", "0", "*", "*", "*"),
            "@weekly" => ("0", "0", "*", "*", "0"),
            "@monthly" => ("0", "0", "1", "*", "*"),
            "@yearly" | "@annually" => ("0", "0", "1", "1", "*"),
            _ => return Err(invalid()),
        };
        format!("{default_seconds} {minute} {hour} {day} {month} {weekday} *")
    } else {
        let (second, minute, hour, day, month, weekday, year) = match fields.as_slice() {
            [minute, hour, day, month, weekday] => {
                (default_seconds, *minute, *hour, *day, *month, *weekday, "*")
            }
            [minute, hour, day, month, weekday, second] => {
                (*second, *minute, *hour, *day, *month, *weekday, "*")
            }
            [minute, hour, day, month, weekday, second, year] => {
                (*second, *minute, *hour, *day, *month, *weekday, *year)
            }
            _ => return Err(invalid()),
        };
        format!(
            "{second} {minute} {hour} {day} {month} {} {year}",
            normalize_weekday(weekday)?
        )
    };

    CronParser::builder()
        .seconds(Seconds::Required)
        .year(Year::Optional)
        .sloppy_ranges(true)
        .build()
        .parse(&translated)
        .map_err(|_| invalid())
}

fn normalize_weekday(field: &str) -> Result<String, ScheduleError> {
    let invalid = || ScheduleError::InvalidCron(field.to_string());
    if field.eq_ignore_ascii_case("LW") {
        return Err(invalid());
    }

    let mut normalized = Vec::new();
    for raw in field.split(',') {
        let uppercase = raw.to_ascii_uppercase();
        if let Some(day) = uppercase.strip_prefix('L')
            && !day.is_empty()
            && day.bytes().all(|byte| byte.is_ascii_digit())
        {
            normalized.push(format!("{day}L"));
            continue;
        }
        // croniter uses leading `L5` for last Friday. croner accepts trailing `5L`, but accepting
        // trailing `L` directly would incorrectly admit Python-invalid `5L`.
        if uppercase.contains('L') {
            return Err(invalid());
        }

        let (range, step) = match uppercase.split_once('/') {
            Some((range, step)) => (range, Some(step.parse::<u8>().map_err(|_| invalid())?)),
            None => (uppercase.as_str(), None),
        };
        let Some((start, end)) = range.split_once('-') else {
            normalized.push(raw.to_string());
            continue;
        };
        let original_start = parse_weekday_number(start).ok_or_else(invalid)?;
        let end = parse_weekday_number(end).ok_or_else(invalid)?;
        let start = if original_start == 7 {
            0
        } else {
            original_start
        };
        let end = if end == 7 { 0 } else { end };
        if start <= end && original_start != 7 {
            normalized.push(raw.to_string());
            continue;
        }

        let mut values = Vec::new();
        let mut value = start;
        loop {
            values.push(value);
            if value == end {
                break;
            }
            value = (value + 1) % 7;
        }
        let step = step.unwrap_or(1);
        if step == 0 {
            return Err(invalid());
        }
        normalized.extend(values.iter().step_by(usize::from(step)).map(u8::to_string));
    }
    if normalized.is_empty() {
        Err(invalid())
    } else {
        Ok(normalized.join(","))
    }
}

fn parse_weekday_number(value: &str) -> Option<u8> {
    match value.to_ascii_uppercase().as_str() {
        "SUN" => Some(0),
        "MON" => Some(1),
        "TUE" => Some(2),
        "WED" => Some(3),
        "THU" => Some(4),
        "FRI" => Some(5),
        "SAT" => Some(6),
        numeric => numeric.parse().ok().filter(|value| *value <= 7),
    }
}

fn zoned(clock: &Clock) -> Result<DateTime<Tz>, ScheduleError> {
    let timezone: Tz = clock
        .timezone
        .parse()
        .map_err(|_| ScheduleError::InvalidTimezone(clock.timezone.clone()))?;
    Utc.timestamp_opt(clock.unix_seconds, 0)
        .single()
        .map(|value| value.with_timezone(&timezone))
        .ok_or(ScheduleError::TimestampOutOfRange(clock.unix_seconds))
}

fn wakeup_from_date(value: DateTime<Tz>) -> ZonedClock {
    ZonedClock::from_datetime(value, value.timezone().to_string(), false)
}

/// Match one expression at a precise clock value.
pub fn cron_matches(expression: Option<&str>, clock: &Clock) -> bool {
    let Some(expression) = expression else {
        return false;
    };
    let Ok(cron) = parse(expression, true) else {
        return false;
    };
    let Ok(timestamp) = zoned(clock) else {
        return false;
    };
    cron.is_time_matching(&timestamp).unwrap_or(false)
}

/// Return the next strictly-later occurrence for an expression.
pub fn next_time(expression: &str, clock: &Clock) -> Result<ZonedClock, ScheduleError> {
    let cron = parse(expression, false)?;
    let timestamp = zoned(clock)?;
    let next = cron
        .find_next_occurrence(&timestamp, false)
        .map_err(|_| ScheduleError::InvalidCron(expression.to_string()))?;

    // croner follows its standard transition cursor after a first-fold reference. Python
    // croniter instead chooses the earliest still-future absolute instant from either fold. During
    // an ambiguous local hour, scan only the bounded duplicate window and compare it with croner's
    // ordinary cursor. The window never exceeds two hours around a one-hour fold.
    if let LocalResult::Ambiguous(_, _) = timestamp
        .timezone()
        .from_local_datetime(&timestamp.naive_local())
    {
        for offset in 1..=7_200 {
            let Some(candidate) = timestamp.checked_add_signed(chrono::Duration::seconds(offset))
            else {
                break;
            };
            if candidate.timestamp() >= next.timestamp() {
                break;
            }
            if cron
                .is_time_matching(&candidate)
                .map_err(|_| ScheduleError::InvalidCron(expression.to_string()))?
            {
                return Ok(wakeup_from_date(candidate));
            }
        }
    }
    Ok(wakeup_from_date(next))
}

fn compare_candidates(left: &Wakeup, right: &Wakeup) -> Ordering {
    left.clock.unix_seconds.cmp(&right.clock.unix_seconds)
}

/// Equivalent to Python `next_wakeup`, with explicit entries and stable ties.
pub fn next_wakeup(
    entries: &[ScheduleEntry],
    clock: &Clock,
    settings: &ScheduleSettings,
) -> Result<Wakeup, ScheduleError> {
    let mut best: Option<Wakeup> = None;
    for entry in entries {
        let Ok(next) = next_time(&entry.expression, clock) else {
            continue;
        };
        let candidate = Wakeup {
            clock: next,
            name: Some(entry.name.clone()),
            label: Some(entry.label.clone()),
        };
        if best
            .as_ref()
            .is_none_or(|current| compare_candidates(&candidate, current).is_lt())
        {
            best = Some(candidate);
        }
    }

    if let Some(best) = best {
        return Ok(best);
    }
    let fallback_unix = clock
        .unix_seconds
        .checked_add(settings.default_wakeup_seconds)
        .ok_or(ScheduleError::ArithmeticOverflow)?;
    let fallback_clock = Clock::new(fallback_unix, clock.timezone.clone());
    Ok(Wakeup {
        clock: fallback_clock.in_timezone_or_utc()?,
        name: None,
        label: None,
    })
}

fn short_label(label: &str) -> &str {
    label.strip_prefix("guerite.").unwrap_or(label)
}

fn relative_date(next: &DateTime<Tz>, reference: &DateTime<Tz>) -> String {
    let local_next = next.with_timezone(&reference.timezone());
    let reference_date = reference.date_naive();
    let next_date = local_next.date_naive();
    let prefix = if next_date == reference_date {
        "today".to_string()
    } else if next_date
        == reference_date
            .succ_opt()
            .expect("finite dates have a next day")
    {
        "tomorrow".to_string()
    } else {
        next_date.to_string()
    };
    format!("{prefix} {}", local_next.format("%H:%M"))
}

/// Equivalent to Python `schedule_summary`, ordered by instant and stable on ties.
pub fn schedule_summary(
    entries: &[ScheduleEntry],
    clock: &Clock,
    settings: &ScheduleSettings,
) -> Vec<SummaryItem> {
    let Ok(reference) = zoned(clock) else {
        return Vec::new();
    };
    let mut events = Vec::new();
    for entry in entries {
        let Ok(next) = next_time(&entry.expression, clock) else {
            continue;
        };
        events.push(SummaryItem {
            rendered: String::new(),
            clock: next,
            name: entry.name.clone(),
            label: entry.label.clone(),
        });
    }
    events.sort_by_key(|event| event.clock.unix_seconds);
    events.truncate(settings.summary_limit);
    for event in &mut events {
        let event_timezone: Tz = event
            .clock
            .timezone
            .parse()
            .map_err(|_| ScheduleError::InvalidTimezone(event.clock.timezone.clone()))
            .unwrap();
        let event_time = Utc
            .timestamp_opt(event.clock.unix_seconds, 0)
            .single()
            .map(|value| value.with_timezone(&event_timezone))
            .unwrap_or(reference);
        event.rendered = format!(
            "{} {} ({})",
            relative_date(&event_time, &reference),
            event.name,
            short_label(&event.label)
        );
    }
    events
}

/// Strip only the wrapper syntax accepted by the prune setting helpers.
pub fn clean_cron_expression(value: Option<&str>) -> Option<&str> {
    let value = value?;
    let mut cleaned = value.trim();
    if cleaned.starts_with('[') && cleaned.ends_with(']') {
        cleaned = cleaned[1..cleaned.len() - 1].trim();
    }
    let is_single_quote = cleaned.starts_with('\'') && cleaned.ends_with('\'');
    let is_double_quote = cleaned.starts_with('"') && cleaned.ends_with('"');
    if is_single_quote || is_double_quote {
        if cleaned.len() == 1 {
            return None;
        }
        cleaned = cleaned[1..cleaned.len() - 1].trim();
    }
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

/// Evaluate the global `_prune_due` policy with caller-owned state.
pub fn prune_due(state: &mut PruneState, expression: Option<&str>, clock: &Clock) -> PruneDue {
    if state.invalid {
        return PruneDue {
            due: false,
            invalid: true,
        };
    }
    let Some(expression) = clean_cron_expression(expression) else {
        return PruneDue {
            due: false,
            invalid: false,
        };
    };
    if !cron_matches(Some(expression), clock) {
        if parse(expression, true).is_err() || zoned(clock).is_err() {
            state.invalid = true;
            return PruneDue {
                due: false,
                invalid: true,
            };
        }
        return PruneDue {
            due: false,
            invalid: false,
        };
    }

    let Ok(timestamp) = zoned(clock) else {
        state.invalid = true;
        return PruneDue {
            due: false,
            invalid: true,
        };
    };
    let local_tick = timestamp.naive_local().and_utc().timestamp();
    let precision = if expression.split_whitespace().count() < 6 {
        60
    } else {
        1
    };
    // Python datetime equality for one ZoneInfo ignores fold, so both repeated
    // wall times deduplicate to the same prune tick.
    let tick = local_tick - local_tick.rem_euclid(precision);
    if state.last_tick_wall_seconds == Some(tick) {
        PruneDue {
            due: false,
            invalid: false,
        }
    } else {
        state.last_tick_wall_seconds = Some(tick);
        PruneDue {
            due: true,
            invalid: false,
        }
    }
}

/// Evaluate `next_prune_time` and latch an invalid expression just like Python.
pub fn next_prune_time(
    state: &mut PruneState,
    expression: Option<&str>,
    clock: &Clock,
) -> Option<ZonedClock> {
    let expression = clean_cron_expression(expression)?;
    if state.invalid {
        return None;
    }
    match next_time(expression, clock) {
        Ok(value) => Some(value),
        Err(_) => {
            state.invalid = true;
            None
        }
    }
}

#[cfg(test)]
#[path = "tests/schedule.rs"]
mod tests;
