"""Hand off open issues and recover previously queued reviews."""

import json
import os
import subprocess


def call(*args):
    return json.loads(subprocess.check_output([os.environ["TASK_INBOX"], *args]))


ready = []
reviewer = {"task_repo": "defs", "task_id": "review"}
for issue in call("issue", "list"):
    key = issue["issue_id"]
    if issue["state"] == "open" and issue["assignee"] is None:
        issue = call("issue", "update", key, "--state", "ready", "--assignee", "defs/review")
    if issue["state"] == "ready" and issue["assignee"] == reviewer:
        ready.append(key)
call("issue", "push")
if ready:
    call("queue", "review", "--params", json.dumps({"issues": ready}))
