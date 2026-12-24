"""Approve / decline link from the "Access request" email. Fakes only."""
import copy
import hashlib
import json
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_access_queue import A, Api, B, KEY, NOW, Q, QUEUE, SES, lf, store  # noqa: E402

TOK = "ab" * 32


def queue(age=3600, email="hal@z.com", **extra):
    q = copy.deepcopy(QUEUE)
    q["items"][email].update(link_hash=hashlib.sha256(TOK.encode()).hexdigest(),
                             link_at=datetime.fromtimestamp(NOW - age, timezone.utc).isoformat(), **extra)
    return q


class ApproveLink(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)
        self.api, self.ses = Api(), SES()

    def call(self, s3, method="GET", act="", tok=TOK):
        with mock.patch.object(lf, "call_pipeline_api", self.api), \
                mock.patch.object(lf.boto3, "client", side_effect=AssertionError("no real AWS client")):
            r = lf._handle_access_approve({"body": f"act={act}"}, {"t": tok}, method, s3=s3, jwt="jwt",
                                          now=NOW, ses=self.ses)
        self.assertNotIn(KEY, json.dumps(r))
        return r

    def untouched(self, s3):
        self.assertEqual((self.api.calls, s3.puts, self.ses.sent), ([], [], []))

    def test_opening_the_link_changes_nothing(self):
        s3 = store(queue(first_name="<b>Hal", last_name="Hold"))
        for m in ("GET", "HEAD"):
            r = self.call(s3, m, "approve")
            self.assertIn(">Approve<", r["body"])
            self.assertIn("hal@z.com", r["body"])
            self.assertNotIn("<b>Hal", r["body"])
        self.untouched(s3)

    def test_approve_once(self):
        s3 = store(queue())
        self.assertIn("Approved", self.call(s3, "POST", "approve")["body"])
        self.assertEqual(self.api.calls, [("PUT", "/people/302.json",
                                           {"person": {"custom_fields": {"custom_label_3923758": 7162165}}})])
        self.assertIn("302", json.loads(s3.objects[(B, A)]))
        self.assertEqual(set(json.loads(s3.objects[(B, Q)])["items"]), {"sue@z.com", "new@z.com"})
        self.assertEqual(len(self.ses.sent), 1)
        self.assertIn(lf.DAQ_LINK_GONE_MSG, self.call(s3, "POST", "approve")["body"])
        self.assertEqual((len(self.api.calls), len(self.ses.sent)), (1, 1))

    def test_decline_sends_nothing(self):
        s3 = store(queue())
        self.assertIn("Declined", self.call(s3, "POST", "decline")["body"])
        self.assertIn("hal@z.com", json.loads(s3.objects[(B, Q)])["declined"])
        self.assertEqual(self.ses.sent, [])

    def test_bad_token_expired_and_unknown_action(self):
        s3 = store(queue())
        self.assertEqual(self.call(s3, "POST", "approve", "x")["statusCode"], 403)
        self.assertEqual(self.call(s3, "POST", "approve", "")["statusCode"], 403)
        self.assertIn(lf.DAQ_LINK_GONE_MSG, self.call(s3, "POST", "approve", "cd" * 32)["body"])
        self.assertIn(">Approve<", self.call(s3, "POST", "remove")["body"])
        self.untouched(s3)
        old = store(queue(age=31 * 86400))
        self.assertIn(lf.DAQ_LINK_GONE_MSG, self.call(old, "POST", "approve")["body"])
        self.untouched(old)

    def test_no_crm_record_and_pipeline_failure(self):
        s3 = store(queue(email="new@z.com"))
        self.assertIn("not in the CRM yet", self.call(s3, "POST", "approve")["body"])
        self.untouched(s3)
        self.api = Api(status=500)
        s3 = store(queue())
        self.assertIn("Nothing changed", self.call(s3, "POST", "approve")["body"])
        self.assertEqual((s3.puts, self.ses.sent), ([], []))

    def test_route_needs_no_page_key(self):
        ev = {"queryStringParameters": {"view": "access-approve", "t": TOK},
              "requestContext": {"http": {"method": "GET"}}}
        with mock.patch.object(lf, "_handle_access_approve", return_value={"statusCode": 200}) as h:
            self.assertEqual(lf.handle_http_request(ev)["statusCode"], 200)
            h.assert_called_once()


if __name__ == "__main__":
    unittest.main()
