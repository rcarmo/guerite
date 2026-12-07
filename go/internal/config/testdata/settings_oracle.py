"""Evaluate only synthetic configuration with the unchanged Python loader."""

import json
from dataclasses import asdict
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from guerite import config  # noqa: E402

rows = []
for case in json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")):
    env = case["env"]
    if "repeat_digits" in case:
        env["GUERITE_HTTP_API_PORT"] = "1" * case["repeat_digits"]
    with patch.object(config, "getenv", side_effect=env.get):
        rows.append(asdict(config.load_settings()))
print(json.dumps(rows, default=sorted))
