import hashlib
import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.tmux import ops
from modules.tmux.ops import generate_agents_md, write_agent_guide


class GuideSafeWriteTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cwd = self.root / "project"
        self.cwd.mkdir()
        env = patch.dict(os.environ, {"H_MESH_STATE_DIR": str(self.root / "state"), "HOME": str(self.root / "home")})
        env.start()
        self.addCleanup(env.stop)
        self.single = True

    def guide(self, agent="bob", **kw):
        return generate_agents_md(agent, "office", port_type="headless", **kw)

    def write(self, *, managed=False, agent="bob", **kw):
        with patch.object(ops, "claude_reads_agents_md", side_effect=lambda *a: (self.single, "test")):
            write_agent_guide(str(self.cwd), agent, "office", port_type="headless", managed=managed, **kw)

    def test_first_write_creates_and_a_refresh_replaces_its_own_guide(self):
        self.write()
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), self.guide())
        self.write(lead="pm")
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), self.guide(lead="pm"))

    def test_edited_or_partial_or_other_agent_guides_are_kept(self):
        mine = self.guide()
        for name, content in (
            ("edited", mine + "\nMy own rule.\n"),
            ("partial", mine.split("## Messaging")[0]),
            ("other agent", self.guide(agent="carol")),
        ):
            with self.subTest(name):
                (self.cwd / "AGENTS.md").write_text(content)
                self.write()
                self.assertEqual((self.cwd / "AGENTS.md").read_text(), content)

    def test_guide_we_wrote_before_and_later_edited_is_no_longer_ours(self):
        self.write()
        edited = (self.cwd / "AGENTS.md").read_text() + "\nextra\n"
        (self.cwd / "AGENTS.md").write_text(edited)
        self.write(lead="pm")
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), edited)

    def test_identical_edited_copies_are_never_both_lost(self):
        text = self.guide() + "\nedited\n"
        (self.cwd / "AGENTS.md").write_text(text)
        (self.cwd / "CLAUDE.md").write_text(text)
        self.write()
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), text)
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), text)

    def test_dual_write_never_replaces_a_project_claude_md(self):
        self.single = False
        (self.cwd / "CLAUDE.md").write_text("mine\n")
        self.write()
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), "mine\n")
        self.assertIn("bob", (self.cwd / "AGENTS.md").read_text())

    def test_dual_write_creates_and_refreshes_its_own_claude_md_then_cleans_up(self):
        self.single = False
        self.write()
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), self.guide())
        self.write(lead="pm")
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), self.guide(lead="pm"))
        self.single = True
        self.write(lead="pm")
        self.assertFalse((self.cwd / "CLAUDE.md").exists())

    def test_symlinks_dangling_directories_and_unreadable_files_are_left_alone(self):
        outside = self.root / "outside.md"
        outside.write_text("precious\n")
        for managed in (False, True):
            for kind in ("link", "dangling", "dir", "unreadable"):
                with self.subTest(managed=managed, kind=kind):
                    path = self.cwd / "AGENTS.md"
                    if path.is_symlink() or path.exists():
                        path.unlink() if not path.is_dir() or path.is_symlink() else path.rmdir()
                    if kind == "link":
                        path.symlink_to(outside)
                    elif kind == "dangling":
                        path.symlink_to(self.root / "missing.md")
                    elif kind == "dir":
                        path.mkdir()
                    else:
                        path.write_text("secret\n")
                        path.chmod(0)
                        if os.access(path, os.R_OK):
                            path.chmod(0o644)
                            continue  # running as root: cannot make a file unreadable
                    self.write(managed=managed)
                    self.assertEqual(outside.read_text(), "precious\n")
                    self.assertFalse((self.root / "missing.md").exists())
                    if kind in ("link", "dangling"):
                        self.assertTrue(path.is_symlink())
                    path.chmod(0o644) if path.is_file() else None

    def test_claude_md_symlinks_are_not_followed_on_dual_write(self):
        self.single = False
        outside = self.root / "outside.md"
        outside.write_text("precious\n")
        (self.cwd / "CLAUDE.md").symlink_to(outside)
        for managed in (False, True):
            self.write(managed=managed)
            self.assertEqual(outside.read_text(), "precious\n")
            self.assertTrue((self.cwd / "CLAUDE.md").is_symlink())

    def test_exclusive_create_does_not_follow_a_link_planted_in_the_race(self):
        outside = self.root / "outside.md"
        outside.write_text("precious\n")
        real = ops._snapshot
        planted = []

        def racing(path):
            snap = real(path)  # the file is absent when this decision is taken ...
            if path.endswith("AGENTS.md") and snap[0] == "absent":
                os.symlink(outside, path)  # ... and a link appears before the exclusive create
                planted.append(path)
            return snap

        with patch.object(ops, "_snapshot", racing):
            self.write()
        self.assertEqual(len(planted), 1)  # the race really happened
        self.assertTrue((self.cwd / "AGENTS.md").is_symlink())  # the link was not replaced ...
        self.assertEqual(os.readlink(self.cwd / "AGENTS.md"), str(outside))
        self.assertEqual(outside.read_text(), "precious\n")  # ... and its target was not written through

    def test_unrecorded_copy_of_the_guide_as_claude_md_survives_a_single_mode_refresh(self):
        self.write()  # single mode: AGENTS.md only, no CLAUDE.md is ever recorded
        (self.cwd / "CLAUDE.md").write_text((self.cwd / "AGENTS.md").read_text())
        self.write(lead="pm")
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), self.guide(lead="pm"))
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), self.guide())

    def test_unrecorded_copy_of_the_guide_as_claude_md_survives_a_dual_mode_refresh(self):
        self.write()
        (self.cwd / "CLAUDE.md").write_text((self.cwd / "AGENTS.md").read_text())
        self.single = False
        self.write(lead="pm")
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), self.guide())

    def test_a_recorded_claude_md_is_not_proof_for_agents_md(self):
        self.single = False
        self.write()
        (self.cwd / "AGENTS.md").write_text("project rules\n")
        (self.cwd / "CLAUDE.md").write_text(self.guide())  # recorded for CLAUDE.md, but...
        self.write(lead="pm")
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), "project rules\n")
        self.assertEqual((self.cwd / "CLAUDE.md").read_text(), self.guide())

    def test_an_edit_made_during_the_claude_probe_is_not_lost_on_dual_write(self):
        self.single = False
        self.write()
        claude = self.cwd / "CLAUDE.md"

        def probe(*_):
            claude.write_text("project rules\n")
            return False, "test"

        with patch.object(ops, "claude_reads_agents_md", side_effect=probe):
            write_agent_guide(str(self.cwd), "bob", "office", lead="pm", port_type="headless", managed=False)
        self.assertEqual(claude.read_text(), "project rules\n")

    def test_an_edit_made_during_the_claude_probe_is_not_removed_in_single_mode(self):
        self.single = False
        self.write()
        claude = self.cwd / "CLAUDE.md"

        def probe(*_):
            claude.write_text(self.guide() + "\nmy edit\n")
            return True, "ok"

        with patch.object(ops, "claude_reads_agents_md", side_effect=probe):
            write_agent_guide(str(self.cwd), "bob", "office", lead="pm", port_type="headless", managed=False)
        self.assertEqual(claude.read_text(), self.guide() + "\nmy edit\n")

    def test_a_replaced_file_with_identical_bytes_is_not_the_approved_snapshot(self):
        self.single = False
        self.write()
        claude = self.cwd / "CLAUDE.md"
        same = claude.read_text()

        def probe(*_):
            claude.unlink()
            claude.write_text(same)  # same bytes, new file
            return False, "test"

        with patch.object(ops, "claude_reads_agents_md", side_effect=probe):
            write_agent_guide(str(self.cwd), "bob", "office", lead="pm", port_type="headless", managed=False)
        self.assertEqual(claude.read_text(), same)

    def test_a_failed_write_is_never_ownership_proof(self):
        with patch.object(ops, "_write_guide_file", return_value=False):
            self.write()
        self.assertFalse((self.cwd / "AGENTS.md").exists())
        (self.cwd / "AGENTS.md").write_text(self.guide())  # the operator's own, same bytes
        self.write(lead="pm")
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), self.guide())

    def test_managed_workspace_still_refreshes_any_regular_guide(self):
        (self.cwd / "AGENTS.md").write_text("stale\n")
        self.write(managed=True)
        self.assertEqual((self.cwd / "AGENTS.md").read_text(), self.guide())

    def test_headless_guide_never_seeds_trust_or_profile_files(self):
        self.write(managed=True, profile="work", cli="claude")
        home = self.root / "home"
        self.assertFalse(home.exists() and any(home.iterdir()))

    def test_ownership_record_holds_hashes_not_text(self):
        self.write()
        record = next((self.root / "state").rglob("bob.json")).read_text()
        self.assertIn(hashlib.sha256(self.guide().encode()).hexdigest(), record)
        self.assertNotIn("Messaging", record)


def open_fds() -> set[str] | None:
    try:
        return set(os.listdir("/proc/self/fd"))
    except OSError:
        return None  # no /proc: the leak checks below are skipped


class GuideSnapshotIdentityTests(unittest.TestCase):
    """The approved guide file is held open, so a same-bytes replacement can never share its inode."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        env = patch.dict(os.environ, {"H_MESH_STATE_DIR": str(self.root / "state"), "HOME": str(self.root / "home")})
        env.start()
        self.addCleanup(env.stop)
        self.path = str(self.root / "CLAUDE.md")

    def test_a_regular_file_is_held_open_until_the_snapshot_is_closed(self):
        Path(self.path).write_text("guide\n")
        snap = ops._snapshot(self.path)
        state, data, ident = snap  # still unpacks as the 3-tuple
        self.assertEqual((state, data), ("ok", b"guide\n"))
        fd = snap.fd
        self.assertIsNotNone(fd)
        info = os.fstat(fd)
        self.assertEqual(ident, (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns))
        self.assertGreaterEqual(info.st_nlink, 1)
        snap.close()
        self.assertIsNone(snap.fd)
        with self.assertRaises(OSError):
            os.fstat(fd)
        snap.close()  # closing twice is harmless

    def test_missing_linked_and_non_regular_paths_open_nothing(self):
        (self.root / "real").write_text("x")
        os.symlink(self.root / "real", self.root / "link")
        os.symlink(self.root / "nowhere", self.root / "dangling")
        (self.root / "dir").mkdir()
        before = open_fds()
        for name, state in (("missing", "absent"), ("link", "unsafe"), ("dangling", "unsafe"), ("dir", "unsafe")):
            with self.subTest(name):
                snap = ops._snapshot(str(self.root / name))
                self.assertEqual((snap[0], snap[1], snap.fd), (state, None, None))
        if hasattr(os, "mkfifo"):
            os.mkfifo(self.root / "fifo")
            snap = ops._snapshot(str(self.root / "fifo"))  # must not block on a writer-less FIFO
            self.assertEqual((snap[0], snap.fd), ("unsafe", None))
        if before is not None:
            self.assertEqual(open_fds(), before)

    def test_repeated_unlink_and_identical_recreate_is_always_drift(self):
        for cycle in range(50):
            with self.subTest(cycle=cycle):
                Path(self.path).write_text("same bytes\n")
                with ops._snapshot(self.path) as snap:
                    old_inode = snap[2][1]
                    os.unlink(self.path)
                    Path(self.path).write_text("same bytes\n")  # same bytes, same size, same tick
                    self.assertNotEqual(os.lstat(self.path).st_ino, old_inode)  # the pinned inode cannot come back
                    self.assertTrue(ops._drifted(self.path, snap))
                os.unlink(self.path)

    def test_unchanged_removed_and_swapped_files_are_told_apart(self):
        Path(self.path).write_text("guide\n")
        with ops._snapshot(self.path) as snap:
            self.assertFalse(ops._drifted(self.path, snap))
            os.unlink(self.path)
            self.assertTrue(ops._drifted(self.path, snap))  # gone
            os.symlink(self.root / "elsewhere", self.path)
            self.assertTrue(ops._drifted(self.path, snap))  # a link now
            os.unlink(self.path)
            Path(self.path).write_text("edited\n")
            self.assertTrue(ops._drifted(self.path, snap))  # other bytes

    def test_an_unlinked_approved_file_is_drift_even_if_the_path_reads_the_same(self):
        Path(self.path).write_text("guide\n")
        with ops._snapshot(self.path) as snap:
            with patch.object(ops, "_inspect", return_value=("ok", b"guide\n")), \
                    patch.object(ops, "_ident", return_value=snap[2]):
                self.assertFalse(ops._drifted(self.path, snap))
                os.unlink(self.path)  # the path "looks" unchanged, the held file has no name left
                self.assertTrue(ops._drifted(self.path, snap))

    def test_a_snapshot_without_a_held_file_still_compares_by_value(self):
        snap = ops._snapshot(self.path)  # absent
        self.assertIsNone(snap.fd)
        self.assertFalse(ops._drifted(self.path, snap))
        self.assertFalse(ops._drifted(self.path, ("absent", None, None)))  # a plain tuple still works
        Path(self.path).write_text("created\n")
        self.assertTrue(ops._drifted(self.path, snap))

    def test_the_guide_probe_runs_with_the_snapshot_open_and_every_fd_is_closed_after(self):
        for single in (False, True):
            with self.subTest(single=single):
                cwd = self.root / f"project-{single}"
                cwd.mkdir()
                kwargs = dict(agent="bob", tenant="office", port_type="headless", managed=False)

                def run(**extra):
                    with patch.object(ops, "claude_reads_agents_md", **extra):
                        ops.write_agent_guide(str(cwd), kwargs["agent"], "office", port_type="headless", managed=False)

                run(side_effect=lambda *a: (single, "test"))
                before = open_fds()
                taken, held_during_probe = [], []
                real_snapshot = ops._snapshot

                def recording(path):
                    snap = real_snapshot(path)
                    taken.append(snap)
                    return snap

                def probe(*_):
                    held_during_probe.extend(os.fstat(snap.fd).st_nlink for snap in taken if snap.fd is not None)
                    return single, "test"

                with patch.object(ops, "_snapshot", side_effect=recording):
                    run(side_effect=probe)
                self.assertEqual(len(taken), 2)
                self.assertTrue(held_during_probe)  # an approved file was open while the probe ran
                self.assertTrue(all(snap.fd is None for snap in taken))
                if before is not None:
                    self.assertEqual(open_fds(), before)

    def test_no_fd_leaks_when_the_probe_raises(self):
        cwd = self.root / "project"
        cwd.mkdir()
        (cwd / "AGENTS.md").write_text("mine\n")
        before = open_fds()
        with patch.object(ops, "claude_reads_agents_md", side_effect=RuntimeError("probe failed")):
            try:
                ops.write_agent_guide(str(cwd), "bob", "office", port_type="headless", managed=True)
            except RuntimeError:
                pass
        if before is not None:
            self.assertEqual(open_fds(), before)

    def test_a_failure_opening_the_second_snapshot_still_closes_the_first(self):
        cwd = self.root / "project"
        cwd.mkdir()
        (cwd / "AGENTS.md").write_text("mine\n")
        opened = []
        real_snapshot = ops._snapshot

        def flaky(path):
            if opened:
                raise MemoryError("second snapshot")
            snap = real_snapshot(path)
            opened.append(snap)
            return snap

        with patch.object(ops, "_snapshot", side_effect=flaky):
            try:
                ops.write_agent_guide(str(cwd), "bob", "office", port_type="headless", managed=True)
            except MemoryError:
                pass  # whether the caller absorbs it or not, nothing may stay open
        self.assertEqual(len(opened), 1)
        self.assertIsNone(opened[0].fd)  # released although the second snapshot never came

    def test_dropping_a_snapshot_without_closing_it_releases_its_fd(self):
        Path(self.path).write_text("guide\n")
        before = open_fds()
        state, data, ident = ops._snapshot(self.path)  # unpacked and discarded: nobody can close it
        self.assertEqual((state, data), ("ok", b"guide\n"))
        if before is not None:
            self.assertEqual(open_fds(), before)
        kept = ops._snapshot(self.path)
        fd = kept.fd
        self.assertIsNotNone(fd)
        os.fstat(fd)  # open while a reference exists
        del kept
        with self.assertRaises(OSError):
            os.fstat(fd)

    def test_the_reader_has_one_fd_owner_so_a_failed_wrap_leaks_nothing(self):
        Path(self.path).write_text("guide\n")
        before = open_fds()
        closed = []
        real_close = os.close

        def spy(fd):
            closed.append(fd)
            real_close(fd)

        for reader in (ops._snapshot, ops._inspect):
            with self.subTest(reader=reader.__name__), \
                    patch.object(ops.os, "fdopen", side_effect=OSError("cannot wrap")), \
                    patch.object(ops.os, "close", side_effect=spy):
                closed.clear()
                result = reader(self.path)
                self.assertEqual(result[0], "unsafe")
                self.assertEqual(len(closed), 1)  # closed exactly once, never twice
        if before is not None:
            self.assertEqual(open_fds(), before)

    def test_a_file_that_stops_being_regular_after_the_lstat_is_closed_once_and_unsafe(self):
        Path(self.path).write_text("guide\n")
        closed = []
        real_close, real_fstat = os.close, os.fstat

        def spy(fd):
            closed.append(fd)
            real_close(fd)

        def directory(fd):
            info = real_fstat(fd)
            return os.stat_result((stat.S_IFDIR | 0o755,) + tuple(info)[1:])

        for reader in (ops._snapshot, ops._inspect):
            with self.subTest(reader=reader.__name__), \
                    patch.object(ops.os, "fstat", side_effect=directory), \
                    patch.object(ops.os, "close", side_effect=spy):
                closed.clear()
                result = reader(self.path)
                self.assertEqual((result[0], result[1]), ("unsafe", None))
                self.assertEqual(len(closed), 1)

    def test_a_same_bytes_replacement_made_during_the_probe_is_not_removed_as_a_generated_duplicate(self):
        cwd = self.root / "managed"
        cwd.mkdir()

        def run(probe):
            with patch.object(ops, "claude_reads_agents_md", side_effect=probe):
                ops.write_agent_guide(str(cwd), "bob", "office", port_type="headless", managed=True)

        run(lambda *a: (False, "test"))  # dual write: AGENTS.md and a generated CLAUDE.md
        claude = cwd / "CLAUDE.md"
        same = claude.read_text()
        self.assertTrue(claude.exists())

        def swap_then_single(*_):
            claude.unlink()
            claude.write_text(same)  # same bytes, a different file
            return True, "test"

        run(swap_then_single)
        self.assertEqual(claude.read_text(), same)  # not the file that was approved: kept
        run(lambda *a: (True, "test"))  # untouched during the probe: removed as before
        self.assertFalse(claude.exists())


if __name__ == "__main__":
    unittest.main()
