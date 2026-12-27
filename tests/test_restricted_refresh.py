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


if __name__ == "__main__":
    unittest.main()
