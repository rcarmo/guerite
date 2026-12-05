use std::error::Error as _;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use guerite_create_config::{
    CreateConfig, CreateConfigError, EndpointBuildError, MountVisibility, preflight_mounts,
};
use serde_json::{Value, json};

fn manifest_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn oracle(payload: &Value) -> Value {
    let python = manifest_directory().join("../../.venv/bin/python");
    let script = manifest_directory().join("tests/python_oracle.py");
    let mut child = Command::new(python)
        .arg(script)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn private Python oracle");
    child
        .stdin
        .take()
        .expect("oracle stdin")
        .write_all(
            serde_json::to_vec(payload)
                .expect("serialize payload")
                .as_slice(),
        )
        .expect("send oracle input");
    let output = child.wait_with_output().expect("wait for oracle");
    assert!(
        output.status.success(),
        "oracle failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("oracle JSON")
}

fn build(attrs: &Value) -> guerite_create_config::CreatePlan {
    CreateConfig::default()
        .build(attrs, "repo:new", "app-guerite-new", |_| {
            MountVisibility::NotVisible
        })
        .expect("build plan")
}

fn omit_null_create_optionals(mut value: Value) -> Value {
    if let Value::Object(object) = &mut value {
        if object
            .get("Env")
            .is_some_and(|value| value.as_array().is_some_and(Vec::is_empty))
        {
            object.remove("Env");
        }
        for key in [
            "Entrypoint",
            "Env",
            "Healthcheck",
            "MacAddress",
            "NetworkingConfig",
            "Runtime",
            "StopTimeout",
            "Volumes",
        ] {
            if object.get(key).is_some_and(Value::is_null) {
                object.remove(key);
            }
        }
    }
    value
}

fn assert_engine_oracle(attrs: &Value) {
    let mut expected = oracle(&json!({"command": "build", "attrs": attrs}));
    // The Python helper is the baseline evidence. Normalize only the
    // deliberately fixed repeated-protocol defect for body equality.
    if let Some(ports) = attrs
        .get("Config")
        .and_then(Value::as_object)
        .and_then(|config| config.get("ExposedPorts"))
        .and_then(Value::as_object)
    {
        let fixed = ports
            .keys()
            .map(|port| {
                let key = if ["tcp", "udp", "sctp"]
                    .iter()
                    .any(|protocol| port.ends_with(&format!("/{protocol}")))
                {
                    port.clone()
                } else {
                    format!("{port}/tcp")
                };
                (key, json!({}))
            })
            .collect();
        expected["engine"]["ExposedPorts"] = Value::Object(fixed);
    }
    let plan = build(attrs);
    // Volume identity repair is a deliberate data-safety hardening over the
    // Python output. Dedicated tests prove the Python omission and Rust fix.
    if !plan.engine_request["HostConfig"]["Mounts"].is_null() {
        expected["engine"]["HostConfig"]["Mounts"] =
            plan.engine_request["HostConfig"]["Mounts"].clone();
    }
    assert_eq!(plan.image, "repo:new");
    assert_eq!(plan.requested_name, "app-guerite-new");
    assert_eq!(
        Value::Object(plan.engine_request.clone()),
        omit_null_create_optionals(expected["engine"].clone())
    );
    if plan.python_sdk_rejected_shell_keyword() {
        assert!(expected["shell_rejected"].is_string());
    } else {
        assert!(expected["shell_rejected"].is_null());
    }
}

#[test]
fn empty_absent_and_zero_values_match_docker_sdk() {
    for attrs in [
        json!({}),
        json!({"Config": null}),
        json!({
            "Config": {
                "User": 0,
                "Tty": null,
                "OpenStdin": null,
                "NetworkDisabled": null,
                "Env": [],
                "Volumes": [],
                "ExposedPorts": {},
                "Labels": [],
                "StopTimeout": 0
            },
            "HostConfig": {}
        }),
    ] {
        if attrs.get("Config").is_some_and(Value::is_null) {
            assert!(matches!(
                CreateConfig::default().build(&attrs, "img", "name", |_| MountVisibility::Unknown),
                Err(CreateConfigError::ConfigMustBeObject)
            ));
            continue;
        }
        assert_engine_oracle(&attrs);
    }
}

#[test]
fn null_optional_create_fields_are_omitted_like_engine_fixture_but_meaningful_values_remain() {
    let attrs = json!({
        "Config": {
            "Cmd": ["test-command"],
            "Entrypoint": null,
            "Env": null,
            "Healthcheck": null,
            "MacAddress": null,
            "StopTimeout": null,
            "Volumes": null,
            "OpenStdin": false,
            "Tty": false,
            "NetworkDisabled": false
        },
        "HostConfig": {
            "Runtime": null,
            "Privileged": false,
            "ReadonlyRootfs": false,
            "Memory": 0,
            "Binds": [],
            "Mounts": []
        },
        "NetworkSettings": {"Networks": {}}
    });
    let plan = build(&attrs);
    for key in [
        "Entrypoint",
        "Env",
        "Healthcheck",
        "MacAddress",
        "NetworkingConfig",
        "Runtime",
        "StopTimeout",
        "Volumes",
    ] {
        assert!(
            !plan.engine_request.contains_key(key),
            "unexpected null {key}"
        );
    }
    assert_eq!(plan.engine_request["OpenStdin"], false);
    assert_eq!(plan.engine_request["Tty"], false);
    assert_eq!(plan.engine_request["NetworkDisabled"], false);
    assert_eq!(plan.engine_request["HostConfig"]["Runtime"], Value::Null);
    assert_eq!(plan.engine_request["HostConfig"]["Memory"], 0);
    assert_eq!(plan.engine_request["HostConfig"]["Binds"], json!([]));
    assert_engine_oracle(&attrs);
}

#[test]
fn empty_environment_is_omitted_but_nonempty_array_and_map_values_survive() {
    for env in [json!([]), json!({})] {
        let attrs = json!({"Config": {"Env": env}});
        let plan = build(&attrs);
        assert_engine_oracle(&attrs);
        assert!(!plan.engine_request.contains_key("Env"));
    }
    let array = build(&json!({"Config": {"Env": ["A=B", "PASSTHROUGH"]}}));
    assert_eq!(array.engine_request["Env"], json!(["A=B", "PASSTHROUGH"]));
    let object = build(&json!({"Config": {"Env": {"B": 0, "A": null}}}));
    assert_eq!(object.engine_request["Env"], json!(["A", "B=0"]));
}

#[test]
fn sdk_normalizes_commands_environment_health_ports_and_volumes() {
    let attrs = json!({
        "Config": {
            "Hostname": "host",
            "Domainname": "example.test",
            "Cmd": "sh -c 'echo hello'",
            "Entrypoint": "python -m app",
            "Env": {"B": "two", "A": null, "ZERO": 0},
            "ExposedPorts": {"80/tcp": {}, "53/udp": {}},
            "Volumes": ["/data", "/cache"],
            "Labels": ["one", "two"],
            "User": 1000,
            "WorkingDir": "/work",
            "OpenStdin": true,
            "Tty": true,
            "NetworkDisabled": false,
            "MacAddress": "02:00:00:00:00:01",
            "Healthcheck": {"test": "curl localhost", "interval": 10},
            "StopSignal": "SIGTERM",
            "StopTimeout": 7
        },
        "Mounts": [
            {"Type": "volume", "Name": "cache-volume", "Destination": "/cache", "RW": true}
        ],
        "HostConfig": {
            "Binds": ["/host:/container:ro"],
            "Mounts": [{"Target": "/data", "Source": "vol", "Type": "volume"}],
            "PortBindings": {"80/tcp": [{"HostIp": "0.0.0.0", "HostPort": "8080"}], "90/tcp": null},
            "Runtime": "runc",
            "RestartPolicy": {"Name": "unless-stopped"},
            "NanoCpus": 0,
            "Memory": null
        }
    });
    assert_engine_oracle(&attrs);
}

#[test]
fn host_config_preserves_false_zero_null_empty_and_unknown_fields() {
    let attrs = json!({
        "Config": {"ExposedPorts": {"0/tcp": {}}},
        "HostConfig": {
            "Binds": null,
            "Mounts": [],
            "PortBindings": {"0/tcp": null},
            "ReadonlyRootfs": false,
            "Memory": 0,
            "UnknownFutureField": {"x": []}
        }
    });
    let plan = build(&attrs);
    assert_eq!(plan.engine_request["HostConfig"], attrs["HostConfig"]);
    assert_engine_oracle(&attrs);
}

#[test]
fn preserves_named_and_anonymous_volume_identity_and_options() {
    let attrs = json!({
        "Config": {"Volumes": {"/data": {}, "/cache": {}}},
        "HostConfig": {"Binds": null},
        "Mounts": [
            {"Type": "volume", "Name": "named-data", "Source": "/engine/data", "Destination": "/data", "Driver": "local", "Mode": "ro,nocopy", "RW": false, "Propagation": ""},
            {"Type": "volume", "Name": "7f9dcache", "Source": "/engine/cache", "Destination": "/cache", "Driver": "local", "Mode": "rw", "RW": true, "Consistency": "cached"}
        ]
    });
    let python = oracle(&json!({"command": "build", "attrs": attrs}));
    let plan = build(&attrs);

    assert!(python["engine"]["HostConfig"].get("Mounts").is_none());
    let mounts = plan.engine_request["HostConfig"]["Mounts"]
        .as_array()
        .expect("preserved mounts");
    assert_eq!(mounts.len(), 2);
    assert_eq!(mounts[0]["Source"], "7f9dcache");
    assert_eq!(mounts[0]["Target"], "/cache");
    assert_eq!(mounts[1]["Source"], "named-data");
    assert_eq!(mounts[1]["Target"], "/data");
    assert_eq!(mounts[1]["ReadOnly"], true);
    assert_eq!(mounts[1]["VolumeOptions"]["NoCopy"], true);
}

#[test]
fn realistic_named_volume_bind_is_same_source_and_preserves_modes() {
    for mode in ["ro,z,nocopy", "rw,Z,nocopy"] {
        let attrs = json!({
            "Config": {"Volumes": {"/data": {}}},
            "HostConfig": {"Binds": [format!("appdata:/data:{mode}")]},
            "Mounts": [{
                "Type": "volume",
                "Name": "appdata",
                "Source": "/var/lib/docker/volumes/appdata/_data",
                "Destination": "/data",
                "Driver": "local",
                "Mode": mode,
                "RW": !mode.contains("ro")
            }]
        });
        let python = oracle(&json!({"command": "build", "attrs": attrs}));
        let plan = build(&attrs);

        assert_eq!(
            plan.engine_request["HostConfig"]["Binds"][0],
            format!("appdata:/data:{mode}")
        );
        assert!(plan.engine_request["HostConfig"].get("Mounts").is_none());
        assert_eq!(
            plan.engine_request["HostConfig"]["Binds"],
            python["engine"]["HostConfig"]["Binds"]
        );
    }
}

#[test]
fn same_target_named_volume_bind_with_wrong_source_is_rejected() {
    let attrs = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {"Binds": ["otherdata:/data:rw"]},
        "Mounts": [{
            "Type": "volume",
            "Name": "appdata",
            "Destination": "/data",
            "RW": true
        }]
    });
    assert!(matches!(
        CreateConfig::default().build(&attrs, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::UnsafeVolume { destination, .. }) if destination == "/data"
    ));
}

#[test]
fn ambiguous_or_unsourceable_volumes_reject_before_lifecycle() {
    let missing_name = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {},
        "Mounts": [{"Type": "volume", "Destination": "/data", "RW": true}]
    });
    assert!(matches!(
        CreateConfig::default().build(&missing_name, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::UnsafeVolume { destination, .. }) if destination == "/data"
    ));

    let wrong_existing_source = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {"Mounts": [{"Type": "volume", "Source": "other", "Target": "/data"}]},
        "Mounts": [{"Type": "volume", "Name": "named-data", "Destination": "/data", "RW": true}]
    });
    assert!(matches!(
        CreateConfig::default().build(&wrong_existing_source, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::UnsafeVolume { destination, .. }) if destination == "/data"
    ));

    let no_matching_mount = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {},
        "Mounts": []
    });
    assert!(matches!(
        CreateConfig::default().build(&no_matching_mount, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::UnsafeVolume { destination, .. }) if destination == "/data"
    ));

    let source_less_host_mount = json!({
        "Config": {"Volumes": {"/data": {}}},
        "HostConfig": {"Mounts": [{"Type": "volume", "Target": "/data"}]},
        "Mounts": [{"Type": "volume", "Name": "named-data", "Destination": "/data", "RW": true}]
    });
    assert!(matches!(
        CreateConfig::default().build(&source_less_host_mount, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::UnsafeVolume { destination, .. }) if destination == "/data"
    ));
}

#[test]
fn safe_port_protocols_fix_python_duplication_bug_with_evidence() {
    let attrs = json!({
        "Config": {"ExposedPorts": {"80/tcp": {}, "53/udp": {}, "5000": {}}}
    });
    let python = oracle(&json!({"command": "build", "attrs": attrs}));
    let plan = build(&attrs);

    assert_eq!(python["engine"]["ExposedPorts"]["80/tcp/tcp"], json!({}));
    assert_eq!(python["engine"]["ExposedPorts"]["53/udp/tcp"], json!({}));
    assert_eq!(plan.engine_request["ExposedPorts"]["80/tcp"], json!({}));
    assert_eq!(plan.engine_request["ExposedPorts"]["53/udp"], json!({}));
    assert_eq!(plan.engine_request["ExposedPorts"]["5000/tcp"], json!({}));
}

#[test]
fn networks_match_sdk_and_preserve_deferred_mac_attachment_effects() {
    let attrs = json!({
        "Config": {},
        "NetworkSettings": {"Networks": {
            "frontend": {
                "Aliases": ["web", "edge"],
                "Links": ["db:database", "cache"],
                "IPAMConfig": {
                    "IPv4Address": "172.20.0.3",
                    "IPv6Address": "",
                    "LinkLocalIPs": []
                },
                "DriverOpts": {"com.example.mode": "fast"},
                "MacAddress": "02:00:00:00:00:05",
                "GwPriority": 9
            },
            "backend": {
                "Aliases": [],
                "Links": {"queue": null, "db": "database"},
                "IPAMConfig": {},
                "DriverOpts": {},
                "MacAddress": null,
                "GwPriority": 1
            }
        }}
    });
    let expected = oracle(&json!({"command": "build", "attrs": attrs}));
    let plan = build(&attrs);

    assert_eq!(
        Value::Object(plan.engine_request.clone()),
        omit_null_create_optionals(expected["engine"].clone())
    );
    assert_eq!(plan.deferred_mac_attachments.len(), 1);
    let deferred = &plan.deferred_mac_attachments[0];
    assert_eq!(deferred.network, "frontend");
    assert_eq!(
        deferred.engine_endpoint_config,
        plan.engine_request["NetworkingConfig"]["EndpointsConfig"]["frontend"]
    );
    assert_eq!(
        plan.ignored_fields["NetworkSettings.Networks.frontend.GwPriority"],
        9
    );
    assert_eq!(
        plan.ignored_fields["NetworkSettings.Networks.backend.GwPriority"],
        1
    );
    assert!(deferred.arguments.aliases.is_some());
    assert_eq!(
        deferred.arguments.links.as_ref().expect("links")["db"],
        "database"
    );
}

#[test]
fn network_false_empty_and_null_match_sdk_omission_rules() {
    let cases = [
        json!({"Config": {}, "NetworkSettings": null}),
        json!({"Config": {}, "NetworkSettings": []}),
        json!({"Config": {}, "NetworkSettings": {"Networks": null}}),
        json!({"Config": {}, "NetworkSettings": {"Networks": false}}),
        json!({"Config": {}, "NetworkSettings": {"Networks": {}}}),
        json!({
            "Config": {},
            "NetworkSettings": {"Networks": {"net": {
                "Aliases": [], "Links": [], "IPAMConfig": false,
                "DriverOpts": false, "MacAddress": 0
            }}}
        }),
    ];
    for attrs in cases {
        assert_engine_oracle(&attrs);
    }
}

#[test]
fn shell_keyword_defect_is_explicit_while_serialization_stays_comparable() {
    let attrs = json!({"Config": {"Shell": ["/bin/bash", "-c"]}});
    let expected = oracle(&json!({"command": "build", "attrs": attrs}));
    let plan = build(&attrs);

    assert!(plan.python_sdk_rejected_shell_keyword());
    assert_eq!(plan.source_shell_config, Some(json!(["/bin/bash", "-c"])));
    assert!(
        expected["shell_rejected"]
            .as_str()
            .expect("error")
            .contains("shell")
    );
    assert_eq!(
        Value::Object(plan.engine_request),
        omit_null_create_optionals(expected["engine"].clone())
    );
}

#[test]
fn gateway_priority_uses_actual_field_with_versioned_fallback() {
    let attrs = json!({
        "Config": {},
        "NetworkSettings": {"Networks": {"net": {"GwPriority": 0, "GatewayPriority": 9}}}
    });
    let old = CreateConfig::default()
        .build(&attrs, "img", "name", |_| MountVisibility::Unknown)
        .expect("old API plan");
    assert_eq!(old.network_attachments[0].priority, Some(0));
    assert!(
        old.engine_request["NetworkingConfig"]["EndpointsConfig"]["net"]
            .get("GwPriority")
            .is_none()
    );
    assert_eq!(
        old.ignored_fields["NetworkSettings.Networks.net.GwPriority"],
        0
    );

    let modern = CreateConfig::default()
        .api_version("1.48")
        .build(&attrs, "img", "name", |_| MountVisibility::Unknown)
        .expect("modern API plan");
    assert_eq!(
        modern.engine_request["NetworkingConfig"]["EndpointsConfig"]["net"]["GwPriority"],
        0
    );
    assert!(modern.ignored_fields.is_empty());
}

#[test]
fn endpoint_api_requirements_are_explicit() {
    let attrs = json!({
        "Config": {},
        "NetworkSettings": {"Networks": {"net": {"MacAddress": "02:00:00:00:00:01"}}}
    });
    let error = CreateConfig::default()
        .api_version("1.24")
        .build(&attrs, "img", "name", |_| MountVisibility::Unknown)
        .expect_err("endpoint MAC requires Docker API 1.25");
    assert!(matches!(&error, CreateConfigError::Endpoint { network, .. } if network == "net"));
    assert_eq!(
        error.to_string(),
        "network net: Docker API 1.25 or newer is required"
    );
    assert_eq!(
        error
            .source()
            .and_then(|cause| cause.downcast_ref::<EndpointBuildError>()),
        Some(&EndpointBuildError::ApiTooOld { required: "1.25" }),
    );
    assert!(matches!(
        CreateConfig::default().api_version("1.24").build(
            &json!({"Config": {"Healthcheck": {"StartPeriod": 2}}}),
            "img",
            "name",
            |_| MountVisibility::Unknown,
        ),
        Err(CreateConfigError::ApiTooOld {
            feature: "healthcheck start period",
            required: "1.29"
        })
    ));
}

#[test]
fn invalid_network_shapes_are_explicit_typed_errors() {
    let attrs = json!({
        "Config": {},
        "NetworkSettings": {"Networks": {"net": {"IPAMConfig": "bad"}}}
    });
    assert!(matches!(
        CreateConfig::default().build(&attrs, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::Endpoint { network, .. }) if network == "net"
    ));

    let attrs = json!({
        "Config": {},
        "NetworkSettings": {"Networks": {"net": {"DriverOpts": "bad"}}}
    });
    assert!(matches!(
        CreateConfig::default().build(&attrs, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::Endpoint { network, .. }) if network == "net"
    ));

    let attrs = json!({
        "Config": {},
        "NetworkSettings": {"Networks": {"net": {"GwPriority": "high"}}}
    });
    assert!(matches!(
        CreateConfig::default().build(&attrs, "img", "name", |_| MountVisibility::Unknown),
        Err(CreateConfigError::InvalidGatewayPriority { network }) if network == "net"
    ));
}

#[test]
fn preflight_matches_python_notifications_but_never_probes_paths() {
    let attrs = json!({
        "Name": "/app",
        "Mounts": [
            {"Type": "bind", "Source": "/private/data", "Destination": "/data"},
            {"Type": "volume", "Name": "archive", "Driver": "nfs", "Destination": "/archive"},
            {"Type": "volume", "Name": "local", "Driver": "local", "Destination": "/local"}
        ]
    });
    let expected = oracle(&json!({"command": "preflight", "attrs": attrs, "notify": true}));
    let mounts = attrs["Mounts"].as_array().expect("mounts");
    let result = preflight_mounts("app", mounts, |_| MountVisibility::NotVisible, true);

    assert_eq!(result.findings.len(), 2);
    assert!(result.blocking_error().is_none());
    let events: Vec<_> = result
        .findings
        .iter()
        .filter_map(|finding| finding.notify_event.clone().map(Value::String))
        .collect();
    assert_eq!(Value::Array(events), expected["events"]);
}

#[test]
fn lifecycle_adapter_exposes_compatible_neutral_payload() {
    let plan = build(&json!({
        "Config": {"Shell": []},
        "HostConfig": {"NetworkMode": "bridge"},
        "NetworkSettings": {"Networks": {"net": {"MacAddress": "02:00:00:00:00:01"}}}
    }));
    let payload = plan.lifecycle_payload().expect("adapter payload");

    assert_eq!(payload.image, "repo:new");
    assert_eq!(payload.name, "app-guerite-new");
    assert_eq!(payload.host_config["NetworkMode"], "bridge");
    assert!(payload.source_has_shell_config);
    assert_eq!(payload.networks.len(), 1);
    assert_eq!(payload.config["Shell"], json!([]));
    assert_eq!(payload.networks[0].network, "net");
    assert_eq!(
        payload.networks[0].mac_address.as_deref(),
        Some("02:00:00:00:00:01")
    );

    assert!(plan.ignored_fields.is_empty());

    let scalar_host = build(&json!({"Config": {}, "HostConfig": 0}));
    assert!(matches!(
        scalar_host.lifecycle_payload(),
        Err(
            guerite_create_config::LifecycleAdapterError::HostConfigMustBeObject {
                actual: "number"
            }
        )
    ));
}
