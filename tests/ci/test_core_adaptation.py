import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from unittest.mock import MagicMock


H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.config import state_dir, state_path
from core.service import Switch, _forward_port_custody, transmission
from core.windowlog import WindowLogTailer
from tools.legacy_names import (
    LEGACY_ALLOW_MARKER,
    legacy_name_violations,
    main as legacy_name_guard_main,
    tracked_blobs,
)


def _fixture_blobs(root: Path):
    return [(path, path.read_bytes()) for path in root.rglob("*") if path.is_file()]


def test_legacy_name_allowance_follows_content_not_line_position(tmp_path: Path):
    session_test = tmp_path / "tests" / "test_session.py"
    session_test.parent.mkdir(parents=True)
    new_violation = "F" + "LOCK_NEW_REFERENCE"
    legitimate_legacy_name = "F" + "LOCK_ALLOW_PLAINTEXT"
    lines = ["# filler"] * 370
    lines.extend(
        (
            f"NEW_SETTING = {new_violation!r}",  # old exempt line 371
            "# inserted line one",
            "# inserted line two",
            f"with patch.dict(os.environ, {{{legitimate_legacy_name!r}: '1'}}): "
            f"{LEGACY_ALLOW_MARKER} {legitimate_legacy_name}",
        )
    )
    session_test.write_text("\n".join(lines) + "\n")

    _, violations = legacy_name_violations(tmp_path, _fixture_blobs(tmp_path))

    assert any("tests/test_session.py:371:" in item for item in violations), (
        "a new legacy reference must fail even when it lands on an old exempt line; "
        f"observed {violations}"
    )
    assert not any("tests/test_session.py:374:" in item for item in violations), (
        "shifting the legitimate legacy reference must not change its verdict; "
        f"observed {violations}"
    )


def test_legacy_name_allowance_cannot_hide_an_unlisted_reference(tmp_path: Path):
    source = tmp_path / "module.py"
    allowed_name = "F" + "LOCK_ALLOW_PLAINTEXT"
    new_violation = "F" + "LOCK_NEW_REFERENCE"
    source.write_text(
        f"VALUES = ({allowed_name!r}, {new_violation!r})  "
        f"{LEGACY_ALLOW_MARKER} {allowed_name}\n"
    )

    _, violations = legacy_name_violations(tmp_path, _fixture_blobs(tmp_path))

    banned_fragment = "f" + "lock"
    assert any(
        "module.py:1:" in item and banned_fragment in item for item in violations
    ), (
        "an explicit allowance must remove only the literal it names; "
        f"observed {violations}"
    )


def test_legacy_name_allowance_does_not_apply_inside_longer_identifier(tmp_path: Path):
    source = tmp_path / "module.py"
    allowed_name = "F" + "LOCK"
    longer_violation = allowed_name + "_NEW_REFERENCE"
    source.write_text(
        f'{allowed_name} = "{longer_violation}"  '
        f"{LEGACY_ALLOW_MARKER} {allowed_name}\n"
    )

    _, violations = legacy_name_violations(tmp_path, _fixture_blobs(tmp_path))

    banned_match = "f" + "lock"
    assert violations == [f"module.py:1: {banned_match}"], (
        "an allowance for one identifier must not erase the same substring "
        f"inside an unlisted longer identifier; observed {violations}"
    )


def test_legacy_name_allowance_respects_unicode_identifier_boundaries(tmp_path: Path):
    source = tmp_path / "module.py"
    allowed_name = "F" + "LOCK"
    unicode_identifier = f"α{allowed_name}β"
    source.write_text(
        f"{allowed_name} = 1; {unicode_identifier} = 2  "
        f"{LEGACY_ALLOW_MARKER} {allowed_name}\n"
    )

    _, violations = legacy_name_violations(tmp_path, _fixture_blobs(tmp_path))

    banned_match = "f" + "lock"
    assert violations == [f"module.py:1: {banned_match}"], (
        "an allowance must not erase its substring from a Unicode identifier; "
        f"observed {violations}"
    )


def test_legacy_name_allowance_must_name_a_literal_on_its_line(tmp_path: Path):
    source = tmp_path / "module.py"
    absent_name = "F" + "LOCK_ALLOW_PLAINTEXT"
    overly_broad_name = "F" + "LOCK"
    source.write_text(
        f"VALUE = 'safe'  {LEGACY_ALLOW_MARKER} {absent_name}\n"
        f"VALUE = {absent_name!r}  {LEGACY_ALLOW_MARKER} {overly_broad_name}\n"
        f"VALUE = {absent_name!r}  {LEGACY_ALLOW_MARKER} F, LOCK_ALLOW_PLAINTEXT\n"
    )

    _, violations = legacy_name_violations(tmp_path, _fixture_blobs(tmp_path))

    banned_match = "f" + "lock"
    assert violations == [
        "module.py:1: invalid legacy allowance",
        "module.py:2: invalid legacy allowance",
        f"module.py:2: {banned_match}",
        "module.py:3: invalid legacy allowance",
        f"module.py:3: {banned_match}",
    ]


def test_legacy_name_guard_reports_source_and_markdown_text(
    tmp_path: Path, capsys
):
    banned_name = "f" + "lock"
    source = tmp_path / "module:part.py"
    documentation = tmp_path / "guide.md"
    source.write_text(f'VALUE = "{banned_name}_source"\n')
    documentation.write_text(f"Do not add {banned_name} documentation.\n")

    result = legacy_name_guard_main(
        tmp_path, [(source, source.read_bytes()), (documentation, documentation.read_bytes())]
    )
    output = capsys.readouterr().out

    assert result == 1
    assert f"guide.md:1: Do not add {banned_name} documentation." in output
    assert f'module:part.py:1: VALUE = "{banned_name}_source"' in output, (
        "a contributor must see the file, line, and offending text for both "
        f"source and documentation violations; observed {output!r}"
    )


def test_legacy_name_guard_scans_dangling_symlink_payload(tmp_path: Path, capsys):
    banned_name = "f" + "lock"
    link = tmp_path / "legacy-link"
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["ln", "-s", f"{banned_name}_predecessor", str(link)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "legacy-link"], check=True)

    result = legacy_name_guard_main(tmp_path)
    output = capsys.readouterr().out

    assert result == 1, (
        "a tracked link payload must not disappear because its target is absent"
    )
    assert f"legacy-link:1: {banned_name}_predecessor" in output


class CoreAdaptationTests(unittest.TestCase):
    def test_tree_contains_no_old_project_names(self):
        repo_root = H_APP.parent
        checked, violations = legacy_name_violations(repo_root, tracked_blobs(repo_root))

        self.assertGreater(checked, 100, "Expected to scan the complete repository")
        self.assertEqual(violations, [], "Old project names found:\n" + "\n".join(violations))

    def test_switch_records_callback_failure_without_raising(self):
        def fail(agent, port_type, envelope):
            raise RuntimeError("edge unavailable")

        switch = Switch(object(), pod="mesh", tenant="office", kick=fail)
        envelope = {"stream_id": "stream", "l2": {"source": "alice"}}
        with patch("core.service._log_observation") as log:
            switch._kick("bob", "tmux", envelope)
        self.assertEqual(log.call_args.args, ("kick_unknown",))
        self.assertIn("edge unavailable", log.call_args.kwargs["reason"])

    def test_switch_without_kick_records_terminal_skip(self):
        switch = Switch(object(), pod="mesh", tenant="office")
        envelope = {"stream_id": "stream", "l2": {"source": "alice"}}
        with patch("core.service._log_observation") as log:
            switch._kick("bob", "tmux", envelope)
        self.assertEqual(log.call_args.args, ("kick_skipped",))
        self.assertEqual(log.call_args.kwargs["destination"], "bob")

    def test_broadcast_without_resolved_type_records_terminal_skip(self):
        kick = MagicMock()
        switch = Switch(object(), pod="mesh", tenant="office", kick=kick)
        envelope = {"stream_id": "stream", "l2": {"source": "alice"}}
        with patch("core.service._log_observation") as log:
            switch._kick("bob", None, envelope)
        kick.assert_not_called()
        self.assertEqual(log.call_args.args, ("kick_skipped",))
        self.assertIn("no delivery attempt started", log.call_args.kwargs["reason"])

    def test_transmission_spawns_module_port_without_envelope_in_argv(self):
        envelope = {"stream_id": "secret", "payload": {"text": "not argv"}}
        with patch("core.service.subprocess.Popen") as popen:
            transmission("bob", "tmux", envelope)
        popen.assert_called_once()
        args, kwargs = popen.call_args
        self.assertEqual(args[0], [sys.executable, "-m", "modules.tmux.port", "bob"])
        self.assertEqual(kwargs["stderr"], subprocess.STDOUT)
        self.assertEqual(kwargs["pass_fds"], (int(kwargs["env"]["H_MESH_LOG_FILE"].rsplit("/", 1)[1]),))
        self.assertEqual(kwargs["env"]["H_MESH_LOG_QUIET"], "1")
        self.assertTrue(kwargs["stdout"].closed)
        self.assertNotIn("secret", popen.call_args.args[0])

    def test_transmission_rejects_unresolved_port_type(self):
        with patch("core.service.subprocess.Popen") as popen:
            with self.assertRaisesRegex(ValueError, "resolved port_type"):
                transmission("bob", None, {})
        popen.assert_not_called()

    def test_port_custody_pipe_publishes_only_valid_json_objects(self):
        raw = b'{"event":"opened","stream_id":"ok"}\nnot-json\n[]\n'
        with (
            patch("core.service.os.fdopen", return_value=io.BytesIO(raw)),
            patch("core.service.publish") as publish,
            patch("core.service.log_record") as record,
        ):
            _forward_port_custody(123, agent="bob")

        publish.assert_called_once_with('{"event":"opened","stream_id":"ok"}')
        self.assertEqual(record.call_count, 2)
        self.assertTrue(all(call.args[:2] == ("switch", "port_custody_parse_error") for call in record.call_args_list))

    def test_state_paths_follow_configured_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.dict(os.environ, {"H_MESH_STATE_DIR": directory}):
                self.assertEqual(state_dir(), Path(directory))
                self.assertEqual(state_path("tasks.jsonl"), Path(directory) / "tasks.jsonl")
                tailer = WindowLogTailer(object(), pod="mesh", tenant="office")
                self.assertEqual(tailer.path, Path(directory) / "window.log.jsonl")

    def test_window_tailer_reports_malformed_custody_instead_of_republishing_it(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "window.log.jsonl"
            path.write_text('not-json\n[]\n', encoding="utf-8")
            redis_client = MagicMock()
            redis_client.get.return_value = 0
            tailer = WindowLogTailer(
                redis_client, pod="mesh", tenant="office", path=path,
            )
            with (
                patch("core.windowlog.publish") as publish_record,
                patch("core.windowlog.log_record") as diagnostic,
            ):
                tailer.poll()

            publish_record.assert_not_called()
            self.assertEqual(diagnostic.call_count, 2)
            self.assertTrue(all(
                call.args[:2] == ("switch", "window_log_parse_error")
                for call in diagnostic.call_args_list
            ))
            redis_client.set.assert_called_with(tailer.offset_key, path.stat().st_size)


if __name__ == "__main__":
    unittest.main()
