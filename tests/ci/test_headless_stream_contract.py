import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from lib import h_agent_contract as contract
from lib.h_agent_contract import (
    StreamAccumulator, build_headless_command, live_event, parse_json_result, parse_stream_event, safe_error,
)


def line(seq, kind, run_id="r1", provider="claude", **fields):
    return json.dumps({"run_id": run_id, "provider": provider, "sequence": seq, "type": kind, **fields})


def completed(seq=3, **fields):
    return line(seq, "run.completed", status="completed", response="final answer", duration_ms=12,
                usage={"input_tokens": 5}, usage_is_incomplete=False, **fields)


def fold(lines, returncode=0, provider="claude"):
    acc = StreamAccumulator(expected_provider=provider)
    accepted = [acc.feed(item) for item in lines]
    return acc, accepted, acc.finalize(returncode, "err")


class StreamCommandTests(unittest.TestCase):
    def test_stream_replaces_json_and_the_default_is_unchanged(self):
        self.assertEqual(build_headless_command("claude"), ["h-agent", "run", "claude", "--json", "-"])
        self.assertEqual(build_headless_command("claude", stream=True), ["h-agent", "run", "claude", "--stream", "-"])
        self.assertEqual(
            build_headless_command("codex", input_json=True, model="m", effort="low", stream=True),
            ["h-agent", "run", "codex", "--input-format", "json", "--model", "m", "--effort", "low", "--stream", "-"],
        )


class ParseStreamEventTests(unittest.TestCase):
    def test_a_well_formed_record_parses_from_text_or_bytes(self):
        text = line(1, "run.started")
        self.assertEqual(parse_stream_event(text)["type"], "run.started")
        self.assertEqual(parse_stream_event(text.encode())["sequence"], 1)

    def test_unusable_records_are_ignored_not_raised(self):
        bad = [
            "", "not json", "[1]", "null", '"x"', b"\xff\xfe",
            line(0, "run.started"), line(-1, "run.started"), line(1, "run.unknown"),
            json.dumps({"run_id": "r", "provider": "claude", "sequence": True, "type": "run.started"}),
            json.dumps({"run_id": "r", "provider": "claude", "sequence": "1", "type": "run.started"}),
            json.dumps({"run_id": "", "provider": "claude", "sequence": 1, "type": "run.started"}),
            json.dumps({"provider": "claude", "sequence": 1, "type": "run.started"}),
            json.dumps({"run_id": "r", "provider": ["x"], "sequence": 1, "type": "run.started"}),
            json.dumps({"run_id": "r", "provider": "claude", "sequence": 1, "type": ["run.started"]}),
            "{" * 5000,
        ]
        for raw in bad:
            with self.subTest(raw=str(raw)[:40]):
                self.assertIsNone(parse_stream_event(raw))

    def test_an_oversized_line_is_ignored(self):
        small = '{"run_id":"r","provider":"c","sequence":1,"type":"run.started"}'
        with patch.object(contract, "STREAM_LINE_MAX_BYTES", len(small) + 5):
            self.assertIsNone(parse_stream_event(line(1, "assistant.delta", text="x" * 100)))
            self.assertIsNone(parse_stream_event(line(1, "assistant.delta", text="x" * 100).encode()))
            self.assertIsNotNone(parse_stream_event(small))


class StreamAccumulatorTests(unittest.TestCase):
    def test_the_answer_comes_only_from_the_terminal_event(self):
        acc, accepted, result = fold([
            line(1, "run.started"),
            line(2, "assistant.delta", text="draft"),
            line(3, "assistant.message", text="a different draft"),
            line(4, "tool.started", tool="Bash", call_id="c1"),
            line(5, "tool.completed", tool="Bash", call_id="c1"),
            completed(6),
        ])
        self.assertTrue(result.ok)
        self.assertEqual((result.response, result.run_id, result.provider, result.duration_ms), ("final answer", "r1", "claude", 12))
        self.assertEqual(result.usage, {"input_tokens": 5})
        self.assertIs(result.usage_is_incomplete, False)
        self.assertTrue(all(event is not None for event in accepted))

    def test_cancelled_discards_the_partial_answer(self):
        _, _, result = fold([line(1, "run.started"), line(2, "assistant.delta", text="half an answ"),
                             line(3, "run.cancelled", status="cancelled", response="half an answer", usage={"input_tokens": 1})], returncode=130)
        self.assertEqual((result.status, result.response, result.ok), ("cancelled", None, False))
        self.assertEqual(result.usage, {"input_tokens": 1})

    def test_failure_keeps_safe_error_and_usage_and_no_response(self):
        _, _, result = fold([line(1, "run.started"), line(2, "assistant.delta", text="partial"),
                             line(3, "run.failed", status="failed", response="partial",
                                  error={"code": "vendor_error", "message": "boom", "exit_code": 2},
                                  usage={"output_tokens": 3}, usage_is_incomplete=True)], returncode=1)
        self.assertEqual((result.status, result.response, result.ok), ("failed", None, False))
        self.assertEqual(result.error["code"], "vendor_error")
        self.assertEqual((result.usage, result.usage_is_incomplete), ({"output_tokens": 3}, True))

    def test_completed_with_a_non_zero_exit_is_not_trusted(self):
        _, _, result = fold([line(1, "run.started"), completed(2)], returncode=1)
        self.assertEqual((result.status, result.response, result.ok), ("failed", None, False))
        self.assertEqual(result.error["code"], "invalid_result")
        self.assertEqual(result.usage, {"input_tokens": 5})

    def test_completed_is_judged_like_a_json_completion(self):
        for change, label in (
            ({"response": 5}, "non-string response"), ({"duration_ms": -1}, "negative duration"),
            ({"error": {"code": "x"}}, "completed with error"), ({"usage": [1]}, "usage not an object"),
        ):
            with self.subTest(label):
                body = {"status": "completed", "response": "a", "duration_ms": 1, "usage": {"input_tokens": 1}, **change}
                _, _, result = fold([line(1, "run.started"), line(2, "run.completed", **body)])
                self.assertEqual((result.status, result.ok), ("failed", False))
        _, _, wrong = fold([line(1, "run.started", provider="codex"), line(2, "run.completed", provider="codex",
                            status="completed", response="a", duration_ms=1)])
        self.assertFalse(wrong.ok)

    def test_events_from_another_run_out_of_order_or_after_the_end_are_ignored(self):
        acc = StreamAccumulator(expected_provider="claude")
        self.assertIsNotNone(acc.feed(line(1, "run.started")))
        self.assertIsNone(acc.feed(line(2, "assistant.delta", run_id="other", text="x")))
        self.assertIsNone(acc.feed(line(2, "assistant.delta", provider="codex", text="x")))
        self.assertIsNotNone(acc.feed(line(3, "assistant.delta", text="x")))
        self.assertIsNone(acc.feed(line(3, "assistant.delta", text="dup")))
        self.assertIsNone(acc.feed(line(2, "assistant.delta", text="late")))
        self.assertIsNotNone(acc.feed(completed(4)))
        self.assertIsNone(acc.feed(line(5, "run.cancelled", status="cancelled")))
        self.assertIsNone(acc.feed(completed(6, )))
        self.assertTrue(acc.finalize(0).ok)

    def test_a_terminal_whose_status_contradicts_its_type_is_rejected_with_usage_kept(self):
        for kind, claim, response in (
            ("run.completed", "cancelled", "an answer"), ("run.completed", "failed", "an answer"),
            ("run.cancelled", "completed", "an answer"), ("run.failed", "completed", "an answer"),
        ):
            with self.subTest(kind=kind, claim=claim):
                _, _, result = fold([line(1, "run.started"), line(2, kind, status=claim, response=response,
                                     duration_ms=4, usage={"input_tokens": 8})])
                self.assertEqual((result.status, result.response, result.ok), ("failed", None, False))
                self.assertEqual((result.error["code"], result.usage, result.duration_ms), ("invalid_result", {"input_tokens": 8}, 4))

    def test_a_missing_or_null_status_is_rejected_with_usage_kept_and_fixed_text(self):
        base = {"response": "an answer", "duration_ms": 4, "usage": {"input_tokens": 8}}
        for label, extra in (("missing", {}), ("null", {"status": None}), ("odd", {"status": "SECRET-xyz"}),
                             ("list", {"status": ["completed"]})):
            with self.subTest(label):
                _, _, result = fold([line(1, "run.started"), line(2, "run.completed", **base, **extra)])
                self.assertEqual((result.status, result.response, result.ok), ("failed", None, False))
                self.assertEqual((result.error["code"], result.usage), ("invalid_result", {"input_tokens": 8}))
                self.assertNotIn("SECRET", json.dumps(result.error))
                self.assertNotIn("completed", result.error["message"])

    def test_no_terminal_event_is_an_incomplete_failure(self):
        for lines in ([], [line(1, "run.started"), line(2, "assistant.delta", text="cut off")]):
            _, _, result = fold(lines)
            self.assertEqual((result.status, result.ok, result.error["code"]), ("failed", False, "incomplete_stream"))

    def test_draft_text_over_the_limit_fails_the_run(self):
        with patch.object(contract, "STREAM_TEXT_MAX_BYTES", 10):
            _, _, result = fold([line(1, "run.started"), line(2, "assistant.delta", text="x" * 11), completed(3)])
        self.assertEqual((result.ok, result.error["code"]), (False, "output_limit"))
        self.assertEqual((result.usage, result.run_id), ({"input_tokens": 5}, "r1"))  # what was reported is kept


class SafeErrorTests(unittest.TestCase):
    def test_only_typed_bounded_printable_fields_survive(self):
        self.assertIsNone(safe_error(None))
        self.assertIsNone(safe_error("boom"))
        self.assertIsNone(safe_error([1]))
        self.assertEqual(safe_error({"code": "c", "message": "m", "exit_code": 2, "stderr": "tok", "x": {}}),
                         {"code": "c", "message": "m", "exit_code": 2})
        for bad in ({"a": 1}, ["x"], 5, True, None, "", "\x00\x1b"):
            self.assertEqual(safe_error({"code": bad})["code"], "run_failed", bad)
        self.assertEqual(safe_error({"code": "a\nb\x07c"})["code"], "abc")
        self.assertEqual(len(safe_error({"code": "x" * 500, "message": "y" * 900})["code"]), 100)
        self.assertEqual(len(safe_error({"code": "c", "message": "y" * 900})["message"]), 500)
        self.assertNotIn("exit_code", safe_error({"code": "c", "exit_code": True}))
        self.assertNotIn("message", safe_error({"code": "c", "message": {"deep": 1}}))

    def test_results_carry_only_the_safe_projection_from_both_contracts(self):
        hostile = {"code": {"nested": ["secret"]}, "message": ["m"], "exit_code": "1", "stderr": "tok"}
        parsed = parse_json_result(json.dumps({"status": "failed", "error": hostile}), 1)
        self.assertEqual(parsed.error, {"code": "run_failed"})
        _, _, streamed = fold([line(1, "run.started"), line(2, "run.failed", status="failed", error=hostile)], returncode=1)
        self.assertEqual(streamed.error, {"code": "run_failed"})


class LiveEventTests(unittest.TestCase):
    def test_only_whitelisted_safe_fields_survive(self):
        event = parse_stream_event(line(
            4, "tool.started", tool="Bash", call_id="c1", args={"cmd": "cat ~/.ssh/id_rsa"}, output="secret", env={"K": "v"},
        ))
        self.assertEqual(live_event(event), {"run_id": "r1", "provider": "claude", "sequence": 4, "type": "tool.started",
                                             "tool": "Bash", "call_id": "c1"})

    def test_terminal_events_drop_the_response_and_reduce_errors(self):
        done = live_event(parse_stream_event(completed(9)))
        self.assertNotIn("response", done)
        self.assertEqual((done["status"], done["duration_ms"], done["usage"]), ("completed", 12, {"input_tokens": 5}))
        failed = live_event(parse_stream_event(line(2, "run.failed", status="failed",
                            error={"code": "c", "message": "m" * 900, "exit_code": 3, "stderr": "tok-123", "extra": 1})))
        self.assertEqual(sorted(failed["error"]), ["code", "exit_code", "message"])
        self.assertEqual(len(failed["error"]["message"]), 500)

    def test_draft_text_is_cut(self):
        event = live_event(parse_stream_event(line(2, "assistant.delta", text="y" * 20000)))
        self.assertEqual(len(event["text"]), 8192)


if __name__ == "__main__":
    unittest.main()
