"""Automatic LinkedIn / IQF requests for the access queue. Fakes only."""
import json
import os
import re
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_access_queue import B, KEY, NOW, Q, SES, SLIM, S3, lf, post  # noqa: E402

DAY = 86400
G, F = "joe@gmail.com", "ann@fund.vc"
LOG = lf.DAQ_ASK_LOG_KEY


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat()


class Pipe:
    def __init__(self, cf=None, status=200):
        self.cf, self.status = cf or {}, status

    def __call__(self, method, endpoint, payload=None, jwt=None, timeout=15):
        return {"status": self.status if method == "GET" else 200, "data": {"id": 1, "custom_fields": self.cf}}


class AutoAsk(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY, "MAILER_CLICK_SECRET": "test-key"})
        p.start(); self.addCleanup(p.stop)

    def store(self, email=G, **item):
        it = dict({"email": email, "person_id": "1", "first_at": iso(NOW), "last_at": iso(NOW)}, **item)
        people = {"people": [{"id": 1, "full_name": "Joe Doe", "email": email, "custom_fields": {}}]}
        return S3({(B, SLIM): json.dumps(people).encode(), (B, lf.WEEKLY_UNSUB_KEY): b"{}",
                   (B, Q): json.dumps({"items": {email: it}, "declined": {}}).encode()})

    def run_at(self, s3, day, pipe=None, ses=None):
        ses = ses or SES()
        with mock.patch.object(lf, "call_pipeline_api", pipe or Pipe()), \
                mock.patch.object(lf.boto3, "client", side_effect=AssertionError("no AWS")):
            lf._daq_auto_ask_run(s3=s3, ses=ses, jwt="jwt", now=NOW + day * DAY)
        return ses.sent

    def days(self, s3, last=60, **kw):
        return [d for d in range(last) if self.run_at(s3, d, **kw)]

    def body(self, m, part="Text"):
        return m["Message"]["Body"][part]["Data"]

    def test_schedule_then_stops(self):
        self.assertEqual(self.days(self.store()), [1, 4, 8, 22])

    def test_same_day_rerun_sends_once(self):
        s3 = self.store()
        self.assertEqual([len(self.run_at(s3, 1)), len(self.run_at(s3, 1))], [1, 0])

    def test_already_asked_before_automation_gets_one_reminder(self):
        s3 = self.store(asked_at=iso(NOW - 19 * DAY), first_at=iso(NOW - 40 * DAY), last_at=iso(NOW - 40 * DAY))
        self.assertIn("Following up", self.body(self.run_at(s3, 0)[0]))
        self.assertEqual(self.days(s3), [])

    def test_rewritten_or_requeued_item_never_restarts(self):
        s3 = self.store()
        for d in range(30):
            self.run_at(s3, d)
        q = json.loads(s3.objects[(B, Q)])
        q["items"][G] = {"email": G, "person_id": "1", "first_at": iso(NOW + 30 * DAY), "last_at": iso(NOW + 30 * DAY)}
        s3.objects[(B, Q)] = json.dumps(q).encode()
        self.assertEqual(self.days(s3, 90), [])

    def test_stops(self):
        for act in ("snooze", "replied", "decline", "approve"):
            s3 = self.store()
            self.run_at(s3, 1)
            post(s3, act, G, Pipe())
            self.assertEqual(self.days(s3), [], act)
            self.assertTrue(json.loads(s3.objects[(B, LOG)])[G]["stop"])

    def test_not_sent(self):
        for kw in ({"linkedin": "https://www.linkedin.com/in/x"}, {"accredited": "intermediary"},
                   {"first_at": iso(NOW - 60 * DAY), "last_at": iso(NOW - 60 * DAY)}):
            self.assertEqual(self.run_at(self.store(**kw), 2), [], kw)
        for cf in ({lf.CF_IQF: 6496840}, {lf.DAQ_IL_FIELD: 7162165}, {lf.CF_EMAIL_STATUS: 3940558},
                   {lf.DAQ_TRANSACTOR_FIELD: 6577160}):
            self.assertEqual(self.run_at(self.store(), 2, Pipe(cf)), [], cf)
        self.assertEqual(self.run_at(self.store(), 2, Pipe(status=500)), [])
        self.assertEqual(self.run_at(self.store("k@rainmakersecurities.com"), 2), [])
        with mock.patch.dict(os.environ, {"MAILER_CLICK_SECRET": ""}):
            self.assertEqual(self.run_at(self.store(), 2), [])

    def test_details_after_request_stop_it(self):
        s3 = self.store()
        self.run_at(s3, 1)
        q = json.loads(s3.objects[(B, Q)])
        q["items"][G]["details_at"] = iso(NOW + 2 * DAY)
        s3.objects[(B, Q)] = json.dumps(q).encode()
        self.assertEqual(self.days(s3), [])

    def test_close_link(self):
        s3 = self.store()
        m = self.run_at(s3, 1)[0]
        self.assertIn(">Close my request</a>", self.body(m, "Html"))
        url = re.search(r"https://\S+access-close\S+", self.body(m)).group(0)
        self.assertNotIn("gmail", url)
        t = {"t": url.rsplit("t=", 1)[1]}
        before = dict(s3.objects)
        self.assertIn("Close my request", lf._handle_access_close(t, "GET", s3=s3)["body"])
        self.assertEqual(before, s3.objects)                      # opening the link changes nothing
        self.assertEqual(lf._handle_access_close({"t": "0" * 24}, "POST", s3=s3)["statusCode"], 500)
        self.assertEqual(before, s3.objects)
        self.assertIn("closed", lf._handle_access_close(t, "POST", s3=s3)["body"])
        self.assertEqual(json.loads(s3.objects[(B, Q)])["items"], {})
        self.assertEqual(self.days(s3), [])

    def test_firm_address_stays_in_main_list(self):
        for email, n in ((G, 0), (F, 1)):
            s3 = self.store(email)
            self.run_at(s3, 1)
            lf._daq_slim_cache.update({"by_id": None, "etag": None})
            html = lf._render_access_queue_section(s3, now=NOW + DAY, jwt="jwt")
            self.assertIn(f"Deal access queue ({n})", html)
            self.assertIn("Next automatic email", html)


if __name__ == "__main__":
    unittest.main()
