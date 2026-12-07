"""Run the unchanged Python monitor at a fixed instant against the test Engine."""

from datetime import datetime
import json
from os import environ
from sys import argv

from docker import DockerClient

from guerite.config import load_settings
from guerite.monitor import metrics_snapshot, run_once, select_monitored_containers

host = argv[1]
environ["DOCKER_HOST"] = host
client = DockerClient(base_url=host)
try:
    settings = load_settings()
    selected = select_monitored_containers(client, settings)
    run_once(client, settings, timestamp=datetime.fromisoformat(argv[2]), containers=selected)
    print(json.dumps({"selected": [container.name for container in selected], "metrics": metrics_snapshot()}))
finally:
    client.close()
