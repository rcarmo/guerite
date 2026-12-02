use std::io::{self, Read};

use guerite_schedule::{
    Clock, PruneState, ScheduleEntry, ScheduleSettings, cron_matches, next_prune_time, next_time,
    next_wakeup, prune_due, schedule_summary,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request {
    Clock {
        unix_seconds: i64,
        timezone: String,
        fallback: bool,
    },
    Match {
        expression: Option<String>,
        clock: Clock,
    },
    Next {
        expression: String,
        clock: Clock,
    },
    Wakeup {
        entries: Vec<ScheduleEntry>,
        clock: Clock,
        settings: ScheduleSettings,
    },
    Summary {
        entries: Vec<ScheduleEntry>,
        clock: Clock,
        settings: ScheduleSettings,
    },
    Prune {
        expression: Option<String>,
        clocks: Vec<Clock>,
        next: Option<Clock>,
    },
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut input = String::new();
    io::stdin().read_to_string(&mut input)?;
    let requests: Vec<Request> = serde_json::from_str(&input)?;
    let mut output = Vec::new();
    for request in requests {
        output.push(match request {
            Request::Clock {
                unix_seconds,
                timezone,
                fallback,
            } => {
                let clock = Clock::new(unix_seconds, timezone);
                let value = if fallback {
                    clock.in_timezone_or_utc()
                } else {
                    clock.in_timezone()
                };
                match value {
                    Ok(value) => json!({"ok": value}),
                    Err(error) => json!({"error": error.to_string()}),
                }
            }
            Request::Match { expression, clock } => {
                json!({"matches": cron_matches(expression.as_deref(), &clock)})
            }
            Request::Next { expression, clock } => {
                json!({"ok": next_time(&expression, &clock).ok()})
            }
            Request::Wakeup {
                entries,
                clock,
                settings,
            } => match next_wakeup(&entries, &clock, &settings) {
                Ok(value) => json!(value),
                Err(error) => json!({"error": error.to_string()}),
            },
            Request::Summary {
                entries,
                clock,
                settings,
            } => json!(schedule_summary(&entries, &clock, &settings)),
            Request::Prune {
                expression,
                clocks,
                next,
            } => {
                let mut state = PruneState::default();
                let due: Vec<Value> = clocks
                    .iter()
                    .map(|clock| json!(prune_due(&mut state, expression.as_deref(), clock)))
                    .collect();
                let next = next
                    .map(|clock| json!(next_prune_time(&mut state, expression.as_deref(), &clock)));
                json!({"due": due, "state": state, "next": next})
            }
        });
    }
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}
