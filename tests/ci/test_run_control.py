import sys
import unittest
from pathlib import Path

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from core.keys import validate_segment
from lib.run_control import CANCEL_TTL_SECONDS, cancel_key


class CancelKeyTests(unittest.TestCase):
    def test_all_digit_ids_work_without_relaxing_core_key_rules(self):
        with self.assertRaises(KeyError):
            validate_segment("1" * 32)  # core still rejects it as a segment
        key = cancel_key("mesh", "office", "bob", "1" * 32)
        self.assertTrue(key.endswith(f":agent:bob:run.cancel.c{'1' * 32}"), key)
        self.assertNotEqual(key, cancel_key("mesh", "office", "bob", "2" * 32))

    def test_usable_ids_and_the_one_key_per_id(self):
        for ident in ("run-1", "abc", "0" * 32, "a" * 32, "x" * 62):
            self.assertEqual(cancel_key("p", "t", "bob", ident), cancel_key("p", "t", "bob", ident))
        self.assertNotEqual(cancel_key("p", "t", "bob", "a"), cancel_key("p", "t", "carol", "a"))

    def test_unusable_ids_are_refused(self):
        for bad in ("", "A", "a.b", "a_b", "a b", "x" * 63, None, 5, "a:b"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                cancel_key("p", "t", "bob", bad)

    def test_the_marker_lives_for_five_minutes(self):
        self.assertEqual(CANCEL_TTL_SECONDS, 300)


if __name__ == "__main__":
    unittest.main()
