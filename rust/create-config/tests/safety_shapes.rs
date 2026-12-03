use guerite_create_config::{CreateConfig, CreateConfigError, MountVisibility, preflight_mounts};
use serde_json::json;

fn build_error(attrs: &serde_json::Value) -> CreateConfigError {
    CreateConfig::default()
        .build(attrs, "example:new", "app-new", |_| {
            MountVisibility::Visible
        })
        .expect_err("unsafe inspect shape must fail create planning")
}

#[test]
fn host_config_invalid_shapes_fail_with_destination_context() {
    let cases = [
        (
            json!({
                "Config": {},
                "HostConfig": [],
                "Mounts": [{
                    "Type": "volume", "Name": "data-volume",
                    "Destination": "/data", "RW": true
                }]
            }),
            "<HostConfig>",
            "array HostConfig",
        ),
        (
            json!({
                "Config": {},
                "HostConfig": {"Binds": "data-volume:/data:rw"},
                "Mounts": [{
                    "Type": "volume", "Name": "data-volume",
                    "Destination": "/data", "RW": true
                }]
            }),
            "<HostConfig.Binds>",
            "expected an array or null",
        ),
        (
            json!({
                "Config": {},
                "HostConfig": {"Mounts": {}},
                "Mounts": [{
                    "Type": "volume", "Name": "data-volume",
                    "Destination": "/data", "RW": true
                }]
            }),
            "<HostConfig.Mounts>",
            "expected an array",
        ),
    ];

    for (attrs, expected_destination, expected_reason) in cases {
        match build_error(&attrs) {
            CreateConfigError::UnsafeVolume {
                destination,
                reason,
            } => {
                assert_eq!(destination, expected_destination);
                assert!(reason.contains(expected_reason), "{reason}");
            }
            error => panic!("unexpected error: {error:?}"),
        }
    }
}

#[test]
fn duplicate_or_conflicting_host_mounts_reject_ambiguous_identity() {
    let duplicate = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {"Mounts": [
            {"Type": "volume", "Source": "data-volume", "Target": "/data"},
            {"Type": "volume", "Source": "data-volume", "Target": "/data"}
        ]},
        "Mounts": [{
            "Type": "volume", "Name": "data-volume",
            "Destination": "/data", "RW": true
        }]
    });
    let error = build_error(&duplicate);
    assert!(matches!(
        error,
        CreateConfigError::UnsafeVolume { destination, reason }
            if destination == "/data" && reason.contains("same Target")
    ));

    let conflicting_mode = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {"Mounts": [{
            "Type": "volume", "Source": "data-volume", "Target": "/data",
            "ReadOnly": true
        }]},
        "Mounts": [{
            "Type": "volume", "Name": "data-volume",
            "Destination": "/data", "RW": true
        }]
    });
    let error = build_error(&conflicting_mode);
    assert!(matches!(
        error,
        CreateConfigError::UnsafeVolume { destination, reason }
            if destination == "/data" && reason.contains("read-only state")
    ));
}

#[test]
fn preflight_ignores_invalid_mount_shapes_and_only_checks_real_bind_sources() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let checked = Arc::new(AtomicUsize::new(0));
    let observer = checked.clone();
    let mounts = json!([
        null,
        7,
        {"Type": 9, "Source": "/ignored"},
        {"Type": "bind"},
        {"Type": "bind", "Source": ""},
        {"Type": "bind", "Source": "/private", "Destination": "/data"}
    ]);
    let result = preflight_mounts(
        "app",
        mounts.as_array().expect("mount fixture array"),
        move |source| {
            assert_eq!(source, "/private");
            observer.fetch_add(1, Ordering::SeqCst);
            MountVisibility::NotVisible
        },
        true,
    );

    assert_eq!(checked.load(Ordering::SeqCst), 1);
    assert_eq!(result.findings.len(), 1);
    let finding = &result.findings[0];
    assert_eq!(finding.destination.as_deref(), Some("/data"));
    assert!(!finding.blocks_create);
    assert_eq!(finding.notify_event, None);
    assert!(finding.message.contains("path not visible here"));
    assert_eq!(result.blocking_error(), None);
}
