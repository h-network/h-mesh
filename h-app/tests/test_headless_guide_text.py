import sys
import unittest
from pathlib import Path

H_APP = Path(__file__).resolve().parents[1]
if str(H_APP) not in sys.path:
    sys.path.insert(0, str(H_APP))

from modules.tmux.ops import generate_agents_md


class HeadlessGuideTextTests(unittest.TestCase):
    def test_tmux_is_the_default_and_keeps_its_task_board(self):
        for kwargs in ({}, {"lead": "pm"}):
            default = generate_agents_md("bob", "office", **kwargs)
            self.assertEqual(default, generate_agents_md("bob", "office", port_type="tmux", **kwargs))
            self.assertIn("## Task board", default)
            self.assertIn("A message arrives in your terminal", default)
            self.assertIn("Always reply through `h-mesh-office send`", default)
            self.assertNotIn("Do NOT also run", default)

    def test_headless_guide_explains_the_automatic_reply(self):
        guide = generate_agents_md("bob", "office", lead="pm", port_type="headless")
        self.assertIn("Each message runs you once, as `h-agent run`", guide)
        self.assertIn("`[message from <name>] <text>`", guide)
        self.assertNotIn("UTC", guide)
        self.assertNotIn("#id", guide)
        self.assertIn("delivered back to the sender automatically", guide)
        self.assertIn("Do NOT also run `h-mesh-office send` to repeat it", guide)
        self.assertIn("OTHER colleagues or the lead", guide)
        self.assertIn("`--context <id>` carries that context's recent turns", guide)
        self.assertNotIn("Always reply through `h-mesh-office send`", guide)
        self.assertNotIn("A message arrives in your terminal", guide)

    def test_headless_guide_includes_task_board_and_shared_sections(self):
        guide = generate_agents_md("bob", "office", lead="pm", port_type="headless")
        self.assertIn("## Task board", guide)
        for board_cmd in (
            "h-mesh-office list",
            "h-mesh-office take",
            "h-mesh-office done --outcome completed|passed|failed",
            'h-mesh-office note "TEXT"',
            "h-mesh-office return",
            "h-mesh-office show ID",
            "before returning",
            "no persistent session stays open",
        ):
            self.assertIn(board_cmd, guide)
        self.assertNotIn("Nothing notifies you about new tickets", guide)
        for needed in (
            "## Colleagues & status", "h-mesh-office peers", "h-mesh-office status",
            "h-mesh-office send -a <name>", "Another office:", "This directory is yours",
            "Never dump credential values", "116771890+h-network@users.noreply.github.com",
        ):
            self.assertIn(needed, guide)

    def test_tmux_guide_board_section_stays_distinct_from_headless(self):
        tmux_guide = generate_agents_md("bob", "office", lead="pm", port_type="tmux")
        headless_guide = generate_agents_md("bob", "office", lead="pm", port_type="headless")
        self.assertIn("Nothing notifies you about new tickets — check it yourself:", tmux_guide)
        self.assertIn("Take a ticket *before* starting work", tmux_guide)
        self.assertNotIn("no persistent session stays open", tmux_guide)
        self.assertNotEqual(tmux_guide, headless_guide)

    def test_headless_guide_keeps_lead_and_worker_framing(self):
        self.assertIn("pm is the lead of this office", generate_agents_md("bob", "o", lead="pm", port_type="headless"))
        lead = generate_agents_md("pm", "o", lead="pm", port_type="headless")
        self.assertIn("You are the lead of this office", lead)
        self.assertIn("clone-to-all", lead)
        self.assertNotIn("is the lead", generate_agents_md("bob", "o", port_type="headless").split("Environment")[0])


if __name__ == "__main__":
    unittest.main()
