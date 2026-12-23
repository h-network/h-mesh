import sys
import unittest
from pathlib import Path

H_APP = Path(__file__).resolve().parents[2] / "h-app"
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.tmux.ops import generate_agents_md


class HeadlessGuideTextTests(unittest.TestCase):
    def test_tmux_is_the_default_and_keeps_its_task_board(self):
        for kwargs in ({}, {"lead": "pm"}):
            default = generate_agents_md("bob", "office", **kwargs)
            self.assertEqual(default, generate_agents_md("bob", "office", port_type="tmux", **kwargs))
            self.assertIn("## Task board", default)
            self.assertIn("A message arrives in your terminal as `[from <name>] …`", default)
            self.assertIn("Always reply through `h-mesh-agent send`", default)
            self.assertNotIn("Do NOT also run", default)

    def test_headless_guide_explains_the_automatic_reply(self):
        guide = generate_agents_md("bob", "office", lead="pm", port_type="headless")
        self.assertIn("Each message runs you once, as `h-agent run`", guide)
        self.assertIn("`[from <name>] <text>`", guide)
        self.assertNotIn("UTC", guide)
        self.assertNotIn("#id", guide)
        self.assertIn("delivered back to the sender automatically", guide)
        self.assertIn("Do NOT also run `h-mesh-agent send` to repeat it", guide)
        self.assertIn("OTHER colleagues, the lead, or the human inbox", guide)
        self.assertIn("`--context <id>` carries that context's recent turns", guide)
        self.assertIn("default rolling `office` context", guide)
        self.assertNotIn("starts fresh", guide)
        self.assertNotIn("Always reply through `h-mesh-agent send`", guide)
        self.assertNotIn("A message arrives in your terminal", guide)


if __name__ == "__main__":
    unittest.main()
