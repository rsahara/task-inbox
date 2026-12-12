"""Exercise a released CLI without the source checkout on sys.path."""

import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile

from task_inbox import __version__


ROOT = Path(__file__).resolve().parents[1]
BUILDER = ROOT / "bin/build-release"
NAME = "task-inbox-" + __version__


def invoke(folder, *args):
    return subprocess.check_output([sys.executable, "-I", *args], cwd=folder,
                                   text=True, timeout=45)


class Distribution(unittest.TestCase):
    def test_version(self):
        expected = f"task-inbox {__version__}"
        self.assertEqual(invoke(ROOT, ROOT / "bin/task-inbox", "--version").strip(), expected)
        result = subprocess.check_output([sys.executable, "-m", "task_inbox", "--version"],
                                         cwd=ROOT, text=True)
        self.assertEqual(result.strip(), expected)

    def test_reproducible_standalone_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for output in ("one", "two"):
                invoke(root, BUILDER, "--output", output)
            manifest = (root / "one/SHA256SUMS").read_text()
            self.assertEqual((root / "two/SHA256SUMS").read_text(), manifest)
            for line in manifest.splitlines():
                digest, filename = line.split()
                self.assertEqual(hashlib.sha256((root / "one" / filename).read_bytes()).hexdigest(),
                                 digest)
            app = root / "one" / (NAME + ".pyz")
            with ZipFile(app) as archive:
                for name in archive.namelist():
                    self.assertTrue(name in ("LICENSE", "__main__.py") or
                                    (name.startswith("task_inbox/") and name.endswith(".py")))
            self.assertEqual(invoke(root, app, "--version").strip(), "task-inbox " + __version__)

    def test_extracted_starter_with_read_only_app_and_two_remotes(self):
        with tempfile.TemporaryDirectory(prefix="inbox trial ' ") as temp:
            root = Path(temp)
            invoke(root, BUILDER, "--output", "dist")
            with ZipFile(root / "dist" / (NAME + "-starter.zip")) as archive:
                archive.extractall(root)
            sample = root / (NAME + "-starter")
            app = sample / "task-inbox.pyz"
            app.chmod(0o444)
            self.assertEqual(app.read_bytes(), (root / "dist" / (NAME + ".pyz")).read_bytes())
            result = invoke(root, sample / "try.py", "sandbox")
            self.assertIn("open -> ready -> reviewed", result)
            self.assertIn("Both main branches unchanged", result)
            self.assertTrue((root / "sandbox/cases.git").is_dir())
            self.assertTrue((root / "sandbox/defs.git").is_dir())
            self.assertFalse(os.access(app, os.X_OK))
