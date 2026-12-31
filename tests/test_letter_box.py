import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import lf  # noqa: E402

ITEMS = [{"company": "Zipline", "headline": "direct", "deal_id": "1", "group": "Robotics"},
         {"company": "UFORCE", "email_co": "UFORCE", "website": True, "group": "Defense"},
         {"company": "A<b", "headline": "SPV", "deal_id": "2", "group": "Robotics"}]


class LetterBox(unittest.TestCase):
    def render(self, intro):
        return lf._render_news_email("Ann", 5, {"letter": True, "intro": intro, "items": ITEMS,
                                                "box_title": "T", "box_note": "N"})

    def test_box_replaces_list(self):
        h = self.render("One.\n\n[[deals]]\n\nTwo.")
        self.assertNotIn("[[deals]]", h)
        self.assertNotIn("Relevant Deals", h)
        self.assertLess(h.index("One."), h.index("Robotics:"))
        self.assertLess(h.index("Robotics:"), h.index("Two."))
        self.assertEqual(h.count("did=1&amp;"), 1)
        self.assertIn("&amp;w=1", h)
        self.assertIn("A&lt;b", h)

    def test_no_marker_unchanged(self):
        h = self.render("One.\n\nTwo.")
        self.assertIn("Relevant Deals", h)
        self.assertNotIn("Robotics:", h)


if __name__ == "__main__":
    unittest.main()
