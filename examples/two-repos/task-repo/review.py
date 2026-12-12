"""Mark the assigned sample issues as reviewed, leaving them open for inspection."""

import json
import os
import subprocess
from pathlib import Path


def call(*args):
    return json.loads(subprocess.check_output([os.environ["TASK_INBOX"], *args]))


payload = json.loads(Path(os.environ["TASK_INBOX_INPUT"]).read_bytes())
keys = [key for batch in payload["batches"] for key in batch["issues"]]
reviewer = {"task_repo": "defs", "task_id": "review"}
if keys:
    for issue in call("issue", "get", *keys):
        if issue["state"] == "ready" and issue["assignee"] == reviewer:
            call("issue", "update", issue["issue_id"], "--state", "reviewed", "--assignee", "-")
    call("issue", "push")
