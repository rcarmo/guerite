"""Replay the existing synthetic Docker-event inputs through Python."""

from dataclasses import replace
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from guerite.__main__ import is_monitored_event  # noqa: E402
from guerite.config import Settings  # noqa: E402

keys = ("update_label", "restart_label", "recreate_label", "health_label")
rows = []
for line in Path(sys.argv[1]).read_text(encoding="utf-8").splitlines():
    event, settings = json.loads(line)["args"]
    overrides = {key: settings["attrs"][key] for key in keys}
    rows.append(is_monitored_event(event, replace(Settings(), **overrides)))
print(json.dumps(rows))
