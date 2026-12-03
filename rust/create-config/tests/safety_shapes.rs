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
fn inspect_volume_rejects_a_bind_mount_or_conflicting_legacy_bind_mode() {
    for (host, expected_reason) in [
        (
            json!({"Mounts": [{"Type": "bind", "Source": "/srv/data", "Target": "/data"}]}),
            "inspect volume conflicts with a non-volume HostConfig mount",
        ),
        (
            json!({"Binds": ["data-volume:/data:ro"]}),
            "HostConfig.Binds and inspect Mount disagree about read-only state",
        ),
    ] {
        let attrs = json!({
            "Config": {"Volumes": {"/data": {}}},
            "HostConfig": host,
            "Mounts": [{"Type": "volume", "Name": "data-volume", "Destination": "/data", "RW": true}]
        });
        assert_eq!(
            build_error(&attrs),
            CreateConfigError::UnsafeVolume {
                destination: "/data".into(),
                reason: expected_reason.into(),
            }
        );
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
fn a_legacy_volume_bind_without_ro_cannot_replace_a_read_only_mount() {
    for bind in ["data-volume:/data", "data-volume:/data:nocopy"] {
        let attrs = json!({
            "Config": {"Volumes": {"/data": {}}},
            "HostConfig": {"Binds": [bind]},
            "Mounts": [{"Type": "volume", "Name": "data-volume", "Destination": "/data", "RW": false}]
        });
        assert_eq!(
            build_error(&attrs),
            CreateConfigError::UnsafeVolume {
                destination: "/data".into(),
                reason: "HostConfig.Binds and inspect Mount disagree about read-only state".into(),
            }
        );
    }
}

#[test]
fn legacy_binds_and_structured_mounts_cannot_share_a_destination() {
    let attrs = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {
            "Binds": ["data-volume:/data:rw"],
            "Mounts": [{"Type": "volume", "Source": "data-volume", "Target": "/data"}]
        },
        "Mounts": [{"Type": "volume", "Name": "data-volume", "Destination": "/data", "RW": true}]
    });
    assert_eq!(
        build_error(&attrs),
        CreateConfigError::UnsafeVolume {
            destination: "/data".into(),
            reason: "HostConfig.Binds and HostConfig.Mounts use the same Target".into(),
        }
    );
}

#[test]
fn explicit_volume_options_require_typed_access_mode_evidence() {
    let opaque = json!({
        "Config": {},
        "HostConfig": {"Mounts": [{
            "Type": "volume", "Source": "data-volume", "Target": "/data", "ReadOnly": "false"
        }]},
        "Mounts": [{"Type": "volume", "Name": "data-volume", "Destination": "/data", "RW": true}]
    });
    assert!(
        matches!(build_error(&opaque), CreateConfigError::UnsafeVolume { destination, reason }
        if destination == "/data" && reason.contains("ReadOnly"))
    );
    let mut invalid_inspect = opaque;
    invalid_inspect["HostConfig"]["Mounts"][0]["ReadOnly"] = json!(false);
    invalid_inspect["Mounts"][0]["RW"] = json!("true");
    assert!(
        matches!(build_error(&invalid_inspect), CreateConfigError::UnsafeVolume { destination, reason }
        if destination == "/data" && reason.contains("inspect RW"))
    );
}

#[test]
fn linux_bind_propagation_is_preserved_when_volumes_are_also_inspected() {
    for propagation in [
        "private", "rprivate", "slave", "rslave", "shared", "rshared",
    ] {
        let binds = json!([format!("/srv/shared:/shared:ro,{propagation}")]);
        let attrs = json!({
            "Config": {"Volumes": {"/data": {}}},
            "HostConfig": {"Binds": binds},
            "Mounts": [
                {"Type": "bind", "Source": "/srv/shared", "Destination": "/shared", "RW": false, "Propagation": propagation},
                {"Type": "volume", "Name": "data-volume", "Destination": "/data", "RW": true}
            ]
        });
        let plan = CreateConfig::default()
            .build(&attrs, "example:new", "app-new", |_| {
                MountVisibility::Visible
            })
            .expect("an unrelated valid bind must not prevent volume recreation");
        assert_eq!(plan.engine_request["HostConfig"]["Binds"], binds);
        assert_eq!(
            plan.engine_request["HostConfig"]["Mounts"],
            json!([
                {"Type": "volume", "Source": "data-volume", "Target": "/data"}
            ])
        );
    }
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
