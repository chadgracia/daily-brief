import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import FakeS3, FakeSES, lf  # noqa: E402

KEY = ("full-pipeline-cache", lf.WEEKLY_UNSUB_KEY)


def _params(pid=42, token=None):
    return {"view": "unsub", "pid": str(pid), "t": token or lf._mailer_token(pid, "unsub")}


class Footer(unittest.TestCase):
    def test_footer_in_weekly_email(self):
        html = lf._render_mailer_email("Al", 42, [], [], {}, None, "")
        self.assertIn("Don&rsquo;t want these weekly updates?", html)
        self.assertIn("?view=unsub&amp;pid=42&amp;t=" + lf._mailer_token(42, "unsub"), html)
        self.assertLess(html.index("DISCLOSURE"), html.index("view=unsub"))

    def test_no_footer_without_pid(self):
        self.assertEqual(lf._weekly_unsub_footer_html(None), "")


class Handler(unittest.TestCase):
    def _run(self, params, method, verdict="human", s3=None, put_status=200):
        s3 = s3 or FakeS3()
        ses = FakeSES()
        calls = []

        def api(m, path, payload=None, jwt=None):
            calls.append((m, path, payload))
            if m == "GET":
                return {"status": 200, "data": {"id": 42, "first_name": "Al", "last_name": "Bo",
                                                "email": "Al@X.com"}}
            return {"status": put_status, "data": {}}

        with mock.patch.object(lf.boto3, "client", side_effect=lambda svc, **k: ses if svc == "ses" else s3), \
                mock.patch.object(lf, "_classify_click", return_value=verdict), \
                mock.patch.object(lf, "get_jwt", return_value="jwt"), \
                mock.patch.object(lf, "call_pipeline_api", side_effect=api):
            res = lf._handle_weekly_unsub(params, method, {"ip": "1.2.3.4", "ua": "x"})
        return res, s3, ses, calls

    def test_bad_token(self):
        res, s3, ses, calls = self._run(_params(token="nope"), "POST")
        self.assertEqual(res["statusCode"], 403)
        self.assertEqual((s3.puts, ses.sent, calls), ([], [], []))

    def test_get_never_writes(self):
        res, s3, ses, calls = self._run(_params(), "GET")
        self.assertIn("Unsubscribe from the weekly updates?", res["body"])
        self.assertEqual((s3.puts, ses.sent, calls), ([], [], []))

    def test_post_human(self):
        res, s3, ses, calls = self._run(_params(), "POST")
        self.assertTrue(json.loads(res["body"])["ok"])
        saved = json.loads(s3.objects[KEY])
        self.assertIn("42", saved["pids"])
        self.assertEqual(saved["emails"], {"al@x.com": "42"})
        puts = [c for c in calls if c[0] == "PUT"]
        self.assertEqual(puts[0][2], {"person": {"custom_fields": {lf.CF_NEWSLETTER: 6609023}}})
        self.assertTrue(any(c[0] == "POST" and c[1] == "/notes.json" for c in calls))
        self.assertEqual(ses.sent[-1]["Destination"]["ToAddresses"], lf.TO_ADDRS)
        self.assertIn("set to Unsubscribed", ses.sent[-1]["Message"]["Body"]["Text"]["Data"])

    def test_pipeline_failure_still_suppressed_and_flagged(self):
        res, s3, ses, _calls = self._run(_params(), "POST", put_status=422)
        self.assertIn(KEY, s3.objects)
        self.assertIn("FAILED", ses.sent[-1]["Message"]["Body"]["Text"]["Data"])

    def test_scanner_changes_nothing_but_tells_chad(self):
        res, s3, ses, calls = self._run(_params(), "POST", verdict="scanner")
        self.assertEqual(s3.puts, [])
        self.assertEqual(calls, [])
        self.assertIn("looked automated", ses.sent[-1]["Message"]["Body"]["Text"]["Data"])
        self.assertNotIn("re unsubscribed", json.loads(res["body"])["message"])   # never claim it worked

    def test_popup_confirm_counts_on_any_network(self):
        res, s3, ses, calls = self._run({**_params(), "confirm": "yes"}, "POST", verdict="scanner")
        self.assertTrue(json.loads(res["body"])["ok"])
        self.assertIn("42", json.loads(s3.objects[KEY])["pids"])
        self.assertTrue(any(c[0] == "PUT" for c in calls))

    def test_confirm_on_get_never_writes(self):
        res, s3, ses, calls = self._run({**_params(), "confirm": "yes"}, "GET")
        self.assertEqual((s3.puts, ses.sent, calls), ([], [], []))

    def test_confirm_needs_a_valid_token(self):
        res, s3, _ses, calls = self._run({**_params(token="nope"), "confirm": "yes"}, "POST")
        self.assertEqual((res["statusCode"], s3.puts, calls), (403, [], []))

    def test_page_has_popup_and_only_real_presses_post(self):
        b = lf._weekly_unsub_page()["body"]
        self.assertIn("Yes, confirm", b)
        self.assertEqual(b.count("if(!e.isTrusted)return;"), 2)
        self.assertEqual(b.count("fetch("), 1)
        self.assertLess(b.index('$("yes").addEventListener'), b.index("fetch("))

    def test_keeps_existing_entries(self):
        s3 = FakeS3({KEY: json.dumps({"pids": {"7": {}}, "emails": {"z@z.com": "7"}}).encode()})
        self._run(_params(), "POST", s3=s3)
        saved = json.loads(s3.objects[KEY])
        self.assertEqual(sorted(saved["pids"]), ["42", "7"])
        self.assertIn("z@z.com", saved["emails"])

    def test_route(self):
        with mock.patch.object(lf, "_handle_weekly_unsub", return_value="ok") as h:
            out = lf.handle_http_request({"queryStringParameters": _params(),
                                          "requestContext": {"http": {"method": "GET"}}})
        self.assertEqual(out, "ok")
        h.assert_called_once()


class Suppression(unittest.TestCase):
    ROWS = [("A", "a@x.com", 1, ()), ("B", "b@x.com", 2, ("B2@Y.com",)),
            ("C", "c@x.com", 3, ()), ("D", "d@x.com", 4, ())]

    def _recipients(self, s3):
        with mock.patch.object(lf.boto3, "client", return_value=s3), \
                mock.patch.object(lf, "_fetch_mailer_rows", return_value=(list(self.ROWS), [])):
            return lf._bulk_recipients(lf.MAILER_SEARCH_ID, set())

    def test_skips_by_pid_and_any_email(self):
        s3 = FakeS3({KEY: json.dumps({"pids": {"1": {}}, "emails": {"b2@y.com": "99"}}).encode()})
        r = self._recipients(s3)
        self.assertEqual([x[1] for x in r["rows"]], ["c@x.com", "d@x.com"])
        self.assertEqual(sorted(x[1] for x in r["blocked_rows"]), ["a@x.com", "b@x.com"])

    def test_missing_file_means_nobody(self):
        r = self._recipients(FakeS3())
        self.assertEqual(len(r["rows"]), 4)

    def test_other_read_error_stops_the_send(self):
        class Broken(FakeS3):
            def get_object(self, Bucket, Key):
                raise Exception("AccessDenied")
        with self.assertRaises(Exception):
            self._recipients(Broken())


if __name__ == "__main__":
    unittest.main()
