"""Demonstrate one handoff in two new, local Git repositories."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parent
APP = ROOT / "task-inbox.pyz"
TOOL = [sys.executable, str(APP if APP.exists() else ROOT.parents[1] / "bin/task-inbox")]


def demo(directory, tool=TOOL):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("GIT_", "TASK_INBOX", "PYTHONPATH"))}
    env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
               GIT_AUTHOR_NAME="Sample", GIT_AUTHOR_EMAIL="demo@example.invalid",
               GIT_COMMITTER_NAME="Sample", GIT_COMMITTER_EMAIL="demo@example.invalid")

    def run(*args):
        return subprocess.check_output(args, cwd=directory, env=env, text=True).strip()

    def git(repo, *args):
        return run("git", "-C", repo, *args)

    def prepare(name, key, files):
        seed = directory / (key + "-seed")
        remote = directory / (key + ".git")
        run("git", "init", "-q", "-b", "main", seed)
        for filename in files:
            shutil.copyfile(ROOT / name / filename, seed / filename)
        git(seed, "add", "--", *files)
        git(seed, "commit", "-qm", "Set up the sample")
        run("git", "clone", "-q", "--bare", seed, remote)
        run("git", "clone", "-q", "--depth=1", "--no-tags", remote.as_uri(), key)
        return git(remote, "rev-parse", "main")

    def cli(*args):
        return json.loads(run(*tool, "--repo", "cases", *args))

    issue_tip = prepare("issue-repo", "cases", ["task-inbox.json"])
    source_tip = prepare("task-repo", "defs", ["tasks.json", "intake.py", "review.py"])
    print(run(*tool, "--version"), flush=True)
    case = cli("issue", "create", "Sample feedback", "--data", '{"text":"Hello"}')
    cli("issue", "push")
    result = cli("run", "start", "feedback", "--source", "defs=defs")
    [final] = cli("issue", "list", "--refresh")
    if (result["tasks"] != ["intake", "review"] or case["issue_id"] != final["issue_id"]
            or final["state"] != "reviewed" or final["revision"] != 3):
        raise RuntimeError("Unexpected handoff result")
    if (git("cases.git", "rev-parse", "main") != issue_tip
            or git("defs.git", "rev-parse", "main") != source_tip):
        raise RuntimeError("A main branch changed during the run")
    print("Tasks: intake -> review")
    print("Issue:", final["issue_id"], "open -> ready -> reviewed")
    print("Both main branches unchanged")
    return final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, nargs="?", help="keep the demo in this new directory")
    args = parser.parse_args()
    if args.directory is None:
        with tempfile.TemporaryDirectory(prefix="task-inbox-demo-") as tmp:
            demo(Path(tmp))
    else:
        if args.directory.exists():
            parser.error("choose a new directory")
        args.directory.mkdir(parents=True)
        demo(args.directory.resolve())
        print("Clones:", args.directory / "cases", "and", args.directory / "defs")


if __name__ == "__main__":
    main()
