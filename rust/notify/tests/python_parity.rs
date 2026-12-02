use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use guerite_notify::{pushover_payload, webhook_payload};
use serde_json::Value;

fn python_payloads(title: &str, message: &str) -> BTreeMap<&'static str, (String, String, String)> {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let script = r#"
import json
import sys
from types import SimpleNamespace

sys.path.insert(0, sys.argv[1])
from guerite import notifier

title, message = sys.argv[2], sys.argv[3]

class Response:
    status = 200
    reason = "OK"

class Connection:
    def __init__(self, netloc, timeout=None):
        self.timeout = timeout
        self.call = None
    def request(self, method, path, body=None, headers=None):
        encoding = "ascii" if headers["Content-Type"] == "application/x-www-form-urlencoded" else "utf-8"
        self.call = (method, path, body.decode(encoding), headers)
        captured.append(self.call)
    def getresponse(self):
        return Response()
    def close(self):
        pass

captured = []
notifier.HTTPSConnection = Connection
notifier.HTTPConnection = Connection
settings = SimpleNamespace(
    pushover_token="token&x",
    pushover_user="u s e r",
    pushover_api="http://example.test:80/pushover/a/../%2e%2e/b?account=%2f",
    webhook_url="http://example.test:8080/webhook/a/../%2e%2e/b?region=%2f",
)
notifier.notify_pushover(settings, title, message)
notifier.notify_webhook(settings, title, message)
print(json.dumps(captured))
"#;
    let output = Command::new("python3")
        .arg("-c")
        .arg(script)
        .arg(repository)
        .arg(title)
        .arg(message)
        .output()
        .expect("python3 is required for oracle parity tests");
    assert!(
        output.status.success(),
        "Python parity oracle failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let values: Value = serde_json::from_slice(&output.stdout).unwrap();
    let rows = values.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let mut result = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        let row = row.as_array().unwrap();
        let key = if index == 0 { "pushover" } else { "webhook" };
        let method = row[0].as_str().unwrap().to_owned();
        let path = row[1].as_str().unwrap();
        let body = row[2].as_str().unwrap().to_owned();
        let content_type = row[3]["Content-Type"].as_str().unwrap();
        result.insert(key, (method, format!("{path}|{content_type}"), body));
    }
    result
}

#[test]
fn production_payloads_match_the_python_oracle_for_unicode_and_controls() {
    for (title, message) in [
        ("plain", "body"),
        ("Guerite on worker-1", "Café + updated 😀"),
        ("quote \" and slash /", "line 1\nline 2\t\u{0001}"),
        ("spaces ~ ! &", "\u{2028} and \\"),
    ] {
        let python = python_payloads(title, message);
        let pushover = python.get("pushover").unwrap();
        assert_eq!(pushover.0, "POST");
        assert_eq!(
            pushover.1,
            "/pushover/a/../%2e%2e/b?account=%2f|application/x-www-form-urlencoded"
        );
        assert_eq!(
            pushover.2,
            pushover_payload("token&x", "u s e r", title, message)
        );

        let webhook = python.get("webhook").unwrap();
        assert_eq!(webhook.0, "POST");
        assert_eq!(
            webhook.1,
            "/webhook/a/../%2e%2e/b?region=%2f|application/json"
        );
        assert_eq!(webhook.2, webhook_payload(title, message));
    }
}
