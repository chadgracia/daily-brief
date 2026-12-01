import io
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import FakeSES, lf  # noqa: E402
from test_send_lock import BUCKET, LockS3  # noqa: E402

KEY = "mailer-send-test.json"
NOW = datetime.now(timezone.utc)


class S3LM(LockS3):
    """LockS3 that reports a LastModified per object."""

    def __init__(self, objects=None, last_modified=None):
        super().__init__(objects)
        self.lm = last_modified

    def get_object(self, Bucket, Key):
        out = super().get_object(Bucket, Key)
        if self.lm is not None:
            out["LastModified"] = self.lm
        return out


def _old(emails, age, extra=None):
    objs = {(BUCKET, KEY): json.dumps({"sent": emails}).encode()}
    objs.update(extra or {})
    return S3LM(objs, NOW - age)


class Helper(unittest.TestCase):
    def test_old_format_inside_window_skips(self):
        s3 = _old(["A@x.com", "b@x.com"], timedelta(days=1))
        self.assertEqual(set(lf._load_recent_sent(s3, KEY)), {"a@x.com", "b@x.com"})

    def test_old_format_older_than_window_does_not_skip(self):
        s3 = _old(["a@x.com"], timedelta(days=lf.SEND_DEDUPE_DAYS, hours=1))
        self.assertEqual(lf._load_recent_sent(s3, KEY), {})

    def test_new_format_prunes_old_entries(self):
        doc = {"sent_at": {"new@x.com": (NOW - timedelta(days=1)).isoformat(),
                           "old@x.com": (NOW - timedelta(days=4)).isoformat(),
                           "bad@x.com": "not a date"},
               "sent": ["bad@x.com", "new@x.com", "old@x.com"]}
        s3 = S3LM({(BUCKET, KEY): json.dumps(doc).encode()}, NOW)  # LastModified ignored for new format
        recent = lf._load_recent_sent(s3, KEY)
        self.assertEqual(set(recent), {"new@x.com"})
        recent["old2@x.com"] = (NOW - timedelta(days=5)).isoformat()
        recent["fresh@x.com"] = NOW.isoformat()
        lf._save_recent_sent(s3, KEY, recent)
        saved = json.loads(s3.objects[(BUCKET, KEY)])
        self.assertEqual(set(saved["sent_at"]), {"new@x.com", "fresh@x.com"})
        self.assertEqual(saved["sent"], ["fresh@x.com", "new@x.com"])

    def test_missing_file_is_empty(self):
        self.assertEqual(lf._load_recent_sent(S3LM(), KEY), {})


ROWS = [("P" + str(i), "p" + str(i) + "@x.com", 100 + i, ()) for i in range(12)] + [
    ("Blk", "b@rainmakersecurities.com", 200, ()),
    ("Nop", "nopid@x.com", None, ()),
]


class Flow(unittest.TestCase):
    def _patches(self, s3, ses):
        return [mock.patch.object(lf.boto3, "client", side_effect=lambda svc, **k: ses if svc == "ses" else s3),
                mock.patch.object(lf, "_fetch_mailer_rows", return_value=(list(ROWS), [])),
                mock.patch.object(lf, "_render_news_email", return_value="<p>x</p>"),
                mock.patch.object(lf, "_render_mailer_email", return_value="<p>x</p>"),
                mock.patch.object(lf, "_merge_send_times"),
                mock.patch.object(lf, "_fetch_json", return_value={"deals": []}),
                mock.patch.object(lf, "_mailer_buyer_counts", return_value={}),
                mock.patch.object(lf, "_mailer_eligible", return_value=([{"id": 1}], [])),
                mock.patch.object(lf, "_load_mailer_selection", return_value={"1"}),
                mock.patch.object(lf, "_mailer_buy_companies", return_value=[])]

    def _call(self, fn, body, s3, ses=None):
        ses = ses or FakeSES()
        ps = self._patches(s3, ses)
        for p in ps:
            p.start()
        try:
            return json.loads(fn(body)["body"]), ses
        finally:
            for p in ps:
                p.stop()

    def _s3(self, extra=None):
        objs = {(BUCKET, "news-mailer.json"): json.dumps({"intro": "hi", "items": []}).encode(),
                (BUCKET, "partner-desk/access.json"): json.dumps({"built_at": "x", "people": {}}).encode()}
        objs.update(extra or {})
        return S3LM(objs, NOW - timedelta(hours=1))

    def test_mid_send_resume_skips_already_sent(self):
        for fn, kind in ((lf._handle_mailer_send, "weekly"), (lf._handle_news_send, "news")):
            s3 = self._s3()
            ses = FakeSES()
            real = ses.send_email
            calls = {"n": 0}

            def crash_after_10(**kw):
                if kw["Source"] == lf.MAILER_FROM:
                    calls["n"] += 1
                    if calls["n"] > 10:
                        raise SystemExit("lambda timeout")
                return real(**kw)
            ses.send_email = crash_after_10
            with self.assertRaises(SystemExit):
                self._call(fn, {"subject": "S"}, s3, ses)
            res, ses2 = self._call(fn, {"subject": "S"}, s3)
            bulk = [m["Destination"]["ToAddresses"][0] for m in ses2.sent if m["Source"] == lf.MAILER_FROM]
            self.assertEqual(bulk, ["p10@x.com", "p11@x.com"], kind)
            self.assertEqual((res["sent"], res["skipped_recent"], res["skipped_no_person_id"]), (2, 10, 1))

    def test_precheck_matches_send_and_writes_nothing(self):
        prog = {(BUCKET, lf._send_progress_key(k, "S")): json.dumps({"sent": ["p0@x.com", "p1@x.com"]}).encode()
                for k in ("weekly", "news")}
        for fn, action, kind, body in (
                (lf._handle_mailer_send, "mailer_send_precheck", "weekly", {"subject": "S", "limit": "10"}),
                (lf._handle_news_send, "news_send_precheck", "news", {"subject": "S"})):
            s3 = self._s3(prog)
            ses = FakeSES()
            # _fetch_mailer_rows (the only Pipeline call) is mocked; any other HTTP call would be a write
            with mock.patch("urllib.request.urlopen", side_effect=AssertionError("Pipeline call")):
                pre, _ = self._call(lambda b: lf._bulk_precheck(b, kind, action == "mailer_send_precheck"),
                                    body, s3, ses)
            self.assertEqual(ses.sent, [], "precheck must not send")
            self.assertEqual(s3.puts, [], "precheck must not write to S3")
            res, _ = self._call(fn, body, s3)
            self.assertEqual(pre["ok"], True)
            self.assertEqual(pre["total"], len(ROWS))
            self.assertEqual(pre["blocked"], res["blocked"])
            self.assertEqual(pre["excluded"], res["excluded_referral_client"])
            self.assertEqual(pre["will_send"], res["sent"])
            self.assertEqual(pre["skipped_recent"], res["skipped_recent"])
            self.assertEqual(pre["skipped_recent"], 2)

    def test_precheck_never_locks_or_sends(self):
        s3 = self._s3()
        ses = FakeSES()
        ses.send_raw_email = mock.Mock(side_effect=AssertionError("raw send"))
        with mock.patch.object(lf, "_acquire_send_lock", side_effect=AssertionError("lock")), \
                mock.patch.object(lf, "_merge_send_times", side_effect=AssertionError("times")):
            for action in ("mailer_send_precheck", "news_send_precheck"):
                pre, _ = self._call(lambda b: lf._bulk_precheck(b, "weekly" if action.startswith("mailer")
                                                                else "news", True), {"subject": "S"}, s3, ses)
                self.assertEqual((pre["will_send"], pre["blocked"], pre["skipped_recent"]), (12, 1, 0))
        self.assertEqual(ses.sent, [])
        self.assertEqual(s3.puts, [])

    def test_precheck_requires_subject(self):
        res = lf._bulk_precheck({"subject": " "}, "weekly", True)
        self.assertEqual(res["statusCode"], 400)

    def test_archive_has_skipped_recent_row_after_failed(self):
        prog = {(BUCKET, lf._send_progress_key("weekly", "S")): json.dumps({"sent": ["p0@x.com"]}).encode()}
        s3 = self._s3(prog)
        ses = FakeSES()
        ses.send_raw_email = mock.Mock(return_value={"MessageId": "r"})
        self._call(lf._handle_mailer_send, {"subject": "S"}, s3, ses)
        data = ses.send_raw_email.call_args.kwargs["RawMessage"]["Data"]
        import email
        msg = email.message_from_string(data)
        html = next(p.get_payload(decode=True).decode() for p in msg.walk() if p.get_content_type() == "text/html")
        header = html.partition("<hr")[0]
        self.assertIn("Skipped (received this subject in last 3 days): 1", header)
        self.assertLess(header.index("Failed: "), header.index("Skipped (received"))
        self.assertLess(header.index("Skipped (received"), header.index("Blocked: "))


if __name__ == "__main__":
    unittest.main()
