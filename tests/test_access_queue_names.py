"""Queue rows show the name typed on the form when Pipeline has a different one."""
import copy
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_access_queue import NOW, QUEUE, lf, store  # noqa: E402


def render(first, last, **extra):
    q = copy.deepcopy(QUEUE)
    q["items"]["sue@z.com"].update(first_name=first, last_name=last, **extra)
    with mock.patch.object(lf, "_daq_catch_up", side_effect=lambda s3, items, *a: items):
        return lf._render_access_queue_pending(store(q), NOW, "jwt")


class Names(unittest.TestCase):
    def test_different_form_name_is_shown(self):
        html = render("Tom", "<Sample>")
        self.assertIn("Sue Self", html)
        self.assertIn("Signed up as Tom &lt;Sample&gt;", html)

    def test_same_or_missing_name_adds_nothing(self):
        self.assertNotIn("Signed up as", render("sue", "SELF"))
        self.assertNotIn("Signed up as", render("", ""))

    def test_parked_row(self):
        html = render("Tom", "Sample", asked_at="2030-03-17T12:00:00+00:00", asked_count=1)
        self.assertIn("Signed up as Tom Sample", html)


if __name__ == "__main__":
    unittest.main()
