import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import lf  # noqa: E402

CONTENT = {
    "flyer": {"title": "Acme: drones", "paragraphs": ["I live in Kyiv & write."],
              "sections": [{"heading": "What it makes", "bullets": ["**Boats** <fast>"]}],
              "terms": [["Fees", "10%"]], "risks": "you could lose it all.",
              "sources": [["Axios", "https://example.com/a?b=1&c=2"]]},
    "items": [{"deal_id": "123", "company": "Acme"}],
    "skip_person_ids": ["7", 8],
}


class Flyer(unittest.TestCase):
    def test_render(self):
        html = lf._render_news_email("Ann", 5, CONTENT)
        self.assertIn("Hello Ann,", html)
        self.assertIn("<b>Boats</b> &lt;fast&gt;", html)
        self.assertIn("Kyiv &amp; write", html)
        self.assertIn(lf._news_click_url(5, "123").replace("&", "&amp;"), html)
        self.assertIn("See the deal", html)
        self.assertIn(lf.MAILER_DISCLOSURE_HTML, html)
        self.assertIn(lf._weekly_unsub_footer_html(5), html)
        self.assertNotIn("Daily Highlight", html)

    def test_validation(self):
        self.assertEqual(lf._news_content_error(CONTENT), "")
        self.assertEqual(lf._news_content_error({"items": []}), "")
        self.assertTrue(lf._news_content_error(dict(CONTENT, items=[])))
        self.assertTrue(lf._news_content_error(dict(CONTENT, skip_person_ids=["Bob"])))
        self.assertTrue(lf._news_content_error(dict(CONTENT, flyer={"terms": ["x"]})))
        self.assertTrue(lf._news_content_error(dict(CONTENT, flyer={"sources": [["x", "javascript:1"]]})))

    def test_skip_list_never_mailed(self):
        rows = [("A", "a@x.com", 7, ()), ("B", "b@x.com", "8", ()), ("C", "c@x.com", 9, ())]
        with mock.patch.object(lf, "_fetch_mailer_rows", return_value=(rows, [])), \
                mock.patch.object(lf, "_load_unsubscribed", return_value={"pids": {}, "emails": {}}), \
                mock.patch.object(lf.boto3, "client"):
            r = lf._bulk_recipients(1, set(), skip_pids=lf._news_skip_pids(CONTENT))
            self.assertEqual([x[1] for x in r["rows"]], ["c@x.com"])
            self.assertEqual(len(r["excluded_rows"]), 2)
            self.assertEqual(len(lf._bulk_recipients(1, set())["rows"]), 3)


if __name__ == "__main__":
    unittest.main()
