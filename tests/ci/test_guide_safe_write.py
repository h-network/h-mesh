import hashlib
import os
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
        real = ops._inspect

        def racing(path):
            result = real(path)
            if path.endswith("AGENTS.md") and result[0] == "absent":
                os.symlink(outside, path)
            return result

        with patch.object(ops, "_inspect", racing):
            self.write()
        self.assertEqual(outside.read_text(), "precious\n")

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


if __name__ == "__main__":
    unittest.main()
