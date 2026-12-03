use super::*;

fn utc(seconds: i64) -> Clock {
    Clock::new(seconds, "UTC")
}

#[test]
fn five_and_six_field_orders_match_croniter() {
    let minute = 1_735_732_800; // 2025-01-01T12:00:00 UTC
    assert!(cron_matches(Some("0 12 * * *"), &utc(minute)));
    assert!(cron_matches(Some("0 12 * * *"), &utc(minute + 59)));
    assert!(!cron_matches(Some("0 13 * * *"), &utc(minute + 59)));
    assert!(cron_matches(Some("0 12 * * * 30"), &utc(minute + 30)));
    assert!(!cron_matches(Some("0 12 * * * 30"), &utc(minute)));
}

#[test]
fn aliases_and_extended_calendar_fields_match_python() {
    assert!(cron_matches(
        Some("@midnight"),
        &utc(1_735_689_600), // 2025-01-01T00:00:00 UTC
    ));
    assert!(cron_matches(
        Some("0 0 L * *"),
        &utc(1_738_281_600), // 2025-01-31T00:00:00 UTC
    ));
    assert!(cron_matches(
        Some("0 0 * * MON#2"),
        &utc(1_736_726_400), // 2025-01-13T00:00:00 UTC
    ));
    assert!(cron_matches(
        Some("0 0 15W * *"),
        &utc(1_736_899_200), // 2025-01-15T00:00:00 UTC
    ));
}

#[test]
fn parser_covers_croniter_year_range_step_and_last_weekday_forms() {
    assert!(cron_matches(Some("0 0 * * * 0 2025"), &utc(1_735_689_600),));
    assert!(!cron_matches(Some("0 0 * * * 0 2025"), &utc(1_767_225_600),));
    assert!(cron_matches(
        Some("0 0 * * 5-1"),
        &utc(1_735_862_400), // 2025-01-04 Saturday
    ));
    assert!(!cron_matches(Some("1/2 * * * *"), &utc(1_735_689_742)));
    assert!(cron_matches(Some("1/2 * * * *"), &utc(1_735_689_682)));
    assert!(cron_matches(Some("0 0 * * L5"), &utc(1_738_281_600)));
    assert!(!cron_matches(Some("0 0 * * 5L"), &utc(1_738_281_600)));
    assert!(!cron_matches(Some("0 0 * * LW"), &utc(1_738_281_600)));
}

#[test]
fn spring_gap_matches_croniter_wall_clock_policy() {
    let reference = Clock::new(1_710_000_000, "America/New_York");
    let next = next_time("30 2 * * *", &reference).unwrap();
    assert_eq!(next.iso8601, "2024-03-10T03:00:00-04:00");
}

#[test]
fn fall_fold_returns_both_one_thirty_occurrences() {
    let reference = Clock::new(1_730_548_800, "America/New_York");
    let first = next_time("30 1 * * *", &reference).unwrap();
    let second = next_time(
        "30 1 * * *",
        &Clock::new(first.unix_seconds, "America/New_York"),
    )
    .unwrap();
    assert_eq!(first.iso8601, "2024-11-03T01:30:00-04:00");
    assert_eq!(second.iso8601, "2024-11-03T01:30:00-05:00");

    let after_first_forty_five = Clock::new(1_730_612_700, "America/New_York");
    let repeated = next_time("30 1 * * *", &after_first_forty_five).unwrap();
    assert_eq!(repeated.iso8601, "2024-11-03T01:30:00-05:00");
    let after_first_fifty = Clock::new(1_730_613_000, "America/New_York");
    let repeated_minutes = next_time("15,45 1 * * *", &after_first_fifty).unwrap();
    assert_eq!(repeated_minutes.iso8601, "2024-11-03T01:15:00-05:00");
}

#[test]
fn invalid_timezone_conversion_falls_back_only_via_explicit_policy() {
    let clock = Clock::new(0, "Not/A_Timezone");
    assert!(clock.in_timezone().is_err());
    let fallback = clock.in_timezone_or_utc().unwrap();
    assert!(fallback.fell_back_to_utc);
    assert_eq!(fallback.timezone, "UTC");
}

#[test]
fn clean_prune_wrappers_match_python() {
    assert_eq!(
        clean_cron_expression(Some("  [ '* * * * *' ]  ")),
        Some("* * * * *")
    );
    assert_eq!(clean_cron_expression(Some(" '' ")), None);
    assert_eq!(clean_cron_expression(Some("'")), None);
    assert_eq!(clean_cron_expression(Some("plain")), Some("plain"));
}

#[test]
fn wakeup_keeps_first_entry_on_equal_instants_and_uses_default() {
    let entries = vec![
        ScheduleEntry {
            name: "first".into(),
            label: "guerite.update".into(),
            expression: "0 12 * * *".into(),
        },
        ScheduleEntry {
            name: "second".into(),
            label: "guerite.restart".into(),
            expression: "0 12 * * *".into(),
        },
    ];
    let wakeup = next_wakeup(&entries, &utc(1_735_732_800), &ScheduleSettings::default()).unwrap();
    assert_eq!(wakeup.name.as_deref(), Some("first"));

    let fallback = next_wakeup(&[], &utc(1_735_732_800), &ScheduleSettings::default()).unwrap();
    assert_eq!(fallback.clock.unix_seconds, 1_735_733_100);
    assert_eq!(fallback.name, None);
}

#[test]
fn summary_is_limited_and_formats_relative_dates() {
    let entries = vec![
        ScheduleEntry {
            name: "today".into(),
            label: "custom".into(),
            expression: "0 13 * * *".into(),
        },
        ScheduleEntry {
            name: "tomorrow".into(),
            label: "guerite.update".into(),
            expression: "0 1 * * *".into(),
        },
    ];
    let summary = schedule_summary(
        &entries,
        &utc(1_735_732_800),
        &ScheduleSettings {
            default_wakeup_seconds: 300,
            summary_limit: 1,
        },
    );
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].rendered, "today 13:00 today (custom)");
}

#[test]
fn prune_latches_invalid_expression_like_python() {
    let mut state = PruneState::default();
    let first = prune_due(&mut state, Some("not cron"), &utc(1_735_732_800));
    assert!(first.invalid);
    assert!(!prune_due(&mut state, Some("* * * * *"), &utc(1_735_732_800)).due);
    assert!(next_prune_time(&mut state, Some("* * * * *"), &utc(1_735_732_800)).is_none());
}

#[test]
fn prune_deduplicates_repeated_dst_wall_time() {
    let mut state = PruneState::default();
    let first = Clock::new(1_730_611_800, "America/New_York");
    let second = Clock::new(1_730_615_400, "America/New_York");
    assert!(prune_due(&mut state, Some("30 1 * * *"), &first).due);
    assert!(!prune_due(&mut state, Some("30 1 * * *"), &second).due);
}

#[test]
fn prune_due_deduplicates_at_python_precision() {
    let mut state = PruneState::default();
    assert!(prune_due(&mut state, Some("0 12 * * *"), &utc(1_735_732_812)).due);
    assert!(!prune_due(&mut state, Some("0 12 * * *"), &utc(1_735_732_859)).due);
    assert!(cron_matches(Some("0 12 * * *"), &utc(1_735_732_812)));
}
