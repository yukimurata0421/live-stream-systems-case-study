"""Only verified files enter a new release. The current selection stays unchanged."""
from contextlib import contextmanager, redirect_stderr, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "ops/scripts"), *sys.path]):
    import stage_shared_release as app


class Gate:
    def __init__(self, reject=None):
        self.reject = reject
        self.checks = []
        self.locked = False

    def check(self, writes):
        assert self.locked
        self.checks.append(writes)
        if self.reject == len(self.checks):
            raise ValueError("stream_reserve_exceeded")
        return {"available_bytes": 150_000_000_000}

    @contextmanager
    def admission(self, writes):
        self.locked = True
        try:
            yield self.check(writes)
        finally:
            self.locked = False


def candidate(tmp_path):
    source = tmp_path / "candidate"
    dest = tmp_path / "releases"
    shared = tmp_path / "shared"
    dest.mkdir()
    (dest / "existing").mkdir()
    (tmp_path / "current").symlink_to(dest / "existing")
    (source / "scripts").mkdir(parents=True)
    for item in app.SHARED:
        (shared / item).mkdir(parents=True)
    (source / "scripts/test.py").write_text("print('ok')")
    (source / "scripts/test.py").chmod(0o664)
    (source / "config.toml").write_text("test=true")
    (source / "config.toml").chmod(0o600)
    (source / "other").write_text("not included")
    manifest = {p: hashlib.sha256((source / p).read_bytes()).hexdigest() for p in ("config.toml", "scripts/test.py")}
    return dict(source=source, manifest=manifest, name="20261224-storage-test", guard=Gate(),
                releases=dest, shared=shared, work_bytes=497*1024**2, install=True)


class ScheduledReleaseTests(TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.folder = Path(root.name)
        self.plan = candidate(self.folder)

    def test_dry_run_counts_live_and_temporary_copies_and_never_writes(self):
        self.plan["install"] = False
        result = app.stage(**self.plan)
        planned, = self.plan["guard"].checks
        self.assertEqual(planned[0][1], result["release_bytes"])
        self.assertGreater(result["release_bytes"], 0)
        self.assertEqual(planned[1][1], 497*1024**2)
        self.assertFalse(result["staged"] or result["selected"])
        self.assertEqual([x.name for x in self.plan["releases"].iterdir()], ["existing"])

    def test_verified_install_keeps_selection_and_cannot_overwrite(self):
        result = app.stage(**self.plan)
        dst = self.plan["releases"] / self.plan["name"]
        self.assertTrue(result["staged"])
        self.assertFalse(result["selected"])
        self.assertEqual({p.name for p in dst.iterdir()}, {"scripts", "config.toml", *app.SHARED})
        for name in app.SHARED:
            self.assertTrue((dst / name).is_symlink())
            self.assertEqual((dst / name).resolve(), self.plan["shared"] / name)
        self.assertEqual((dst / "config.toml").stat().st_mode & 0o777, 0o600)
        self.assertEqual((self.folder / "current").resolve(), dst.parent / "existing")
        self.assertEqual(len(self.plan["guard"].checks), 2)
        with self.assertRaisesRegex(ValueError, "release_exists"):
            app.stage(**self.plan)

    def test_denied_before_copy_or_before_publication_preserves_previous(self):
        for which in (1, 2):
            with self.subTest(check=which):
                gate = Gate(reject=which)
                with self.assertRaisesRegex(ValueError, "reserve_exceeded"):
                    app.stage(**{**self.plan, "guard": gate})
                self.assertEqual([p.name for p in self.plan["releases"].iterdir()], ["existing"])
                self.assertFalse(gate.locked)

    def test_manifest_cannot_read_shared_or_escaping_paths(self):
        for name in ("../bad", "/tmp/absolute", "assets/shared", ".env", ".runtime/status", "a/../../b"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "manifest_entry"):
                manifest = {**self.plan["manifest"], name: "a"*64}
                app.stage(**{**self.plan, "manifest": manifest})

    def test_reject_invalid_inputs_and_bad_hash_leaves_no_partial_release(self):
        for change in ("mode", "link", "hash", "id", "negative"):
            with self.subTest(change=change), TemporaryDirectory(dir=self.folder) as work:
                plan = candidate(Path(work))
                config = plan["source"] / "config.toml"
                if change == "mode":
                    config.chmod(0o640)
                elif change == "link":
                    config.rename(plan["source"] / "copy")
                    config.symlink_to(plan["source"] / "copy")
                elif change == "hash":
                    plan["manifest"]["scripts/test.py"] = "0"*64
                elif change == "id":
                    plan["name"] = "20261224-test/other"
                else:
                    plan["work_bytes"] = -1
                with self.assertRaises(ValueError):
                    app.stage(**plan)
                self.assertEqual([p.name for p in plan["releases"].iterdir()], ["existing"])

    def test_no_replace_is_enforced_by_kernel(self):
        old, new = self.folder / "old", self.folder / "new"
        old.mkdir()
        new.mkdir()
        with self.assertRaises(FileExistsError):
            app.rename_new(new, old)
        self.assertTrue(old.is_dir() and new.is_dir())

    def test_cli_reports_admission_in_json_without_a_traceback(self):
        manifest = self.folder / "release.json"
        manifest.write_text(json.dumps(self.plan["manifest"]))
        for reject in (True, False):
            output, errors = io.StringIO(), io.StringIO()
            with (
                self.subTest(reject=reject),
                patch.object(app.os, "geteuid", return_value=1000),
                patch.object(sys, "path", list(sys.path)),
                patch.dict(sys.modules, stream_v3_storage_guard=Gate(reject=1 if reject else None)),
                redirect_stdout(output), redirect_stderr(errors),
            ):
                rc = app.main(["--source", str(self.plan["source"]), "--manifest", str(manifest),
                               "--releases", str(self.plan["releases"]), "--shared", str(self.plan["shared"]),
                               "--release", self.plan["name"], "--work-bytes", "1000"])
                row = json.loads(output.getvalue())
                self.assertEqual(rc, int(reject))
                self.assertIs(row["admitted"], not reject)
                self.assertFalse(row["selected"])
                self.assertEqual(errors.getvalue(), "")
                self.assertFalse((self.plan["releases"] / self.plan["name"]).exists())
                if reject:
                    self.assertEqual(row["reason"], "stream_reserve_exceeded")
                else:
                    self.assertFalse(row["staged"])
                    self.assertEqual(row["files"], 2)
