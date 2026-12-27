"""Hourly / daily refresh of restricted-issuers.json. Fakes only."""
import json
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_access_queue import B, NOW, S3, SES, lf  # noqa: E402


class Refresh(unittest.TestCase):
    A, O = {"id": 1, "name": "AMCA"}, {"id": 2, "name": "Other"}

    def setUp(self):
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)

    def run_it(self, before, after, ok=True, daily=False, hourly=None):
        objs = {(B, lf.RESTRICTED_KEY): json.dumps({"companies": before}).encode()}
        if hourly is not None:
            at = datetime.fromtimestamp(NOW - hourly * 3600, timezone.utc).isoformat()
            objs[(B, lf.RESTRICTED_HOURLY_KEY)] = json.dumps({"at": at}).encode()
        self.s3, ses = S3(objs), SES()

        def build():
            if ok:
                self.s3.objects[(B, lf.RESTRICTED_KEY)] = json.dumps({"companies": after}).encode()
            return {"ok": ok, "reason": "x"}
        with mock.patch.object(lf, "build_restricted", build):
            lf.refresh_restricted(daily=daily, s3=self.s3, ses=ses, now=NOW)
        return [m["Message"]["Subject"]["Data"] for m in ses.sent]

    def test_changes_are_emailed(self):
        self.assertEqual(self.run_it([self.A], [self.A, self.O]), ["Restricted list updated: Other"])
        self.assertEqual(self.run_it([self.A, self.O], [self.A]), ["Restricted list updated: Other"])
        self.assertEqual(self.run_it([self.A], [self.A]), [])
        self.assertIn((B, lf.RESTRICTED_HOURLY_KEY), self.s3.objects)

    def test_daily_warnings(self):
        self.assertEqual(self.run_it([], [], daily=True), [])             # hourly never set up: no nagging
        self.assertEqual(self.run_it([], [], daily=True, hourly=1), [])
        self.assertIn("has stopped", self.run_it([], [], daily=True, hourly=30)[0])
        self.assertIn("could not", self.run_it([], [], ok=False, daily=True)[0])


class Mailers(unittest.TestCase):
    """Weekly and news mailers: restricted companies are never offered or sent."""
    def setUp(self):
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        self.addCleanup(lambda: lf._restricted_names_cache.update(at=9e12, names=frozenset()))
        lf._restricted_names_cache.update(at=9e12, names=frozenset({"badco"}))

    def test_restricted_dropped_everywhere(self):
        self.assertTrue(lf._is_no_solicit("Bad Co"))
        self.assertTrue(lf._is_no_solicit("OpenEvidence"))
        self.assertFalse(lf._is_no_solicit("Acme"))
        self.assertFalse(lf._is_no_solicit(""))
        d = [{"id": i, "company": {"id": i, "name": n}, "deal_stage": {"id": lf.STAGE_FIRM}, "custom_fields": {}} for i, n in ((1, "BadCo"), (2, "Acme"))]
        with mock.patch.object(lf, "_deal_side", lambda x: "SELL"):
            self.assertEqual([x["id"] for x in lf._mailer_eligible(d)[0]], [2])
        content, cut = lf._news_send_content({"items": [{"company": "BadCo"}, {"company": "Acme"}]})
        self.assertEqual(([i["company"] for i in content["items"]], cut), (["Acme"], 1))

    def test_send_gate(self):
        from test_partner_desk import REAL_RESTRICTED_GATE as gate
        now = datetime.now(timezone.utc).isoformat()
        for ok, objs, refused in ((True, {}, False), (False, {"built_at": now}, False),
                                  (False, {"built_at": "2026-01-01T00:00:00+00:00"}, True), (False, None, True)):
            s3 = S3({} if objs is None else {(B, lf.RESTRICTED_KEY): json.dumps(objs).encode()})
            with mock.patch.object(lf, "refresh_restricted", return_value={"ok": ok}):
                self.assertEqual(bool(gate(s3)), refused, (ok, objs))

    def test_sends_refused_when_gate_fails(self):
        with mock.patch.object(lf, "_restricted_send_gate", return_value="Nothing sent: x"), \
                mock.patch.object(lf.boto3, "client", return_value=S3({})), \
                mock.patch.object(lf, "_acquire_send_lock", side_effect=AssertionError("must not start")):
            for h in (lf._handle_mailer_send, lf._handle_news_send):
                self.assertEqual(h({"subject": "s"})["statusCode"], 503)


if __name__ == "__main__":
    unittest.main()
