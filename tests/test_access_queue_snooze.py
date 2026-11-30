"""Deal access queue: Snooze 30d / Wake now, and the 14-day no-name / not-in-CRM cleanup.
Fake S3, Pipeline and SES; no AWS, no live Pipeline write, no email."""
import json
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_access_queue import B, Q, NOW, Api, SES, post, store  # noqa: E402
from test_partner_desk import lf  # noqa: E402

DAY = 86400


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="seconds")


def item(email, pid=None, first_at=NOW - DAY, last_at=None, **kw):
    d = {"email": email, "person_id": pid, "reason": "signup",
         "first_at": iso(first_at), "last_at": iso(last_at if last_at is not None else first_at)}
    d.update(kw)
    return d


def render(s3, now=NOW):
    with mock.patch.object(lf, "call_pipeline_api", side_effect=AssertionError("no Pipeline call")), \
            mock.patch.object(lf, "_daq_live_person_id", return_value=None), \
            mock.patch.object(lf.boto3, "client", side_effect=AssertionError("no real AWS client")):
        return lf._render_access_queue_pending(s3, now, "jwt")


def queue(s3):
    return json.loads(s3.objects[(B, Q)])


class Snooze(unittest.TestCase):
    def test_snooze_post_sets_fields_and_keeps_other_keys(self):
        q = {"items": {"hal@z.com": item("hal@z.com", "302")}, "declined": {"x@y.com": "2030-01-01"},
             "auto_approved": {"a@b.com": {"auto_approved_at": iso(NOW)}}, "intermediaries": {"i@j.com": {}}}
        s3, api, ses = store(q), Api(), SES()
        r = post(s3, "snooze", "hal@z.com", api, ses=ses)
        self.assertEqual(r["statusCode"], 303)
        self.assertTrue(r["headers"]["Location"].endswith("#access-queue"))
        saved = queue(s3)
        it = saved["items"]["hal@z.com"]
        self.assertEqual(it["snoozed_at"], iso(NOW))
        self.assertEqual(it["snoozed_until"], iso(NOW + 30 * DAY))
        for k in ("declined", "auto_approved", "intermediaries"):
            self.assertEqual(saved[k], q[k])
        self.assertEqual(api.calls, [])
        self.assertEqual(ses.sent, [])

    def test_snooze_unknown_email_changes_nothing(self):
        s3 = store({"items": {}, "declined": {}})
        before = s3.objects[(B, Q)]
        r = post(s3, "snooze", "nobody@z.com", Api())
        self.assertEqual(r["statusCode"], 200)
        self.assertEqual(s3.objects[(B, Q)], before)

    def test_snooze_hides_item_and_excludes_from_count(self):
        q = {"items": {"hal@z.com": item("hal@z.com", "302"),
                       "sue@z.com": item("sue@z.com", "305", snoozed_at=iso(NOW - DAY),
                                         snoozed_until=iso(NOW + 29 * DAY))}, "declined": {}}
        html = render(store(q))
        self.assertIn("Deal access queue (1)", html)
        self.assertIn("Snoozed (1)", html)
        self.assertIn("<details", html)
        main, snoozed = html.split("<details", 1)
        self.assertNotIn("sue@z.com", main)
        self.assertIn("sue@z.com", snoozed)
        self.assertIn("Wakes " + iso(NOW + 29 * DAY)[:10], snoozed)
        self.assertIn('value="wake"', snoozed)
        self.assertIn('value="decline"', snoozed)
        self.assertIn("Snooze 30d", main)
        self.assertIn("#6b7280", main)
        self.assertIn("Snooze hides the request for 30 days and sends nothing; it comes back sooner "
                      "if they ask again.", html)

    def test_no_snoozed_section_when_none(self):
        html = render(store({"items": {"hal@z.com": item("hal@z.com", "302")}, "declined": {}}))
        self.assertNotIn("Snoozed (", html)
        self.assertNotIn("Back from snooze", html)

    def test_newer_last_at_wakes_it(self):
        q = {"items": {"sue@z.com": item("sue@z.com", "305", first_at=NOW - 5 * DAY, last_at=NOW - 60,
                                         snoozed_at=iso(NOW - 2 * DAY), snoozed_until=iso(NOW + 28 * DAY))},
             "declined": {}}
        html = render(store(q))
        self.assertIn("Deal access queue (1)", html)
        self.assertNotIn("Snoozed (", html)
        self.assertIn("Back from snooze", html)

    def test_expired_snooze_shows_back_from_snooze(self):
        q = {"items": {"sue@z.com": item("sue@z.com", "305", first_at=NOW - 40 * DAY,
                                         snoozed_at=iso(NOW - 31 * DAY), snoozed_until=iso(NOW - DAY))},
             "declined": {}}
        html = render(store(q))
        self.assertIn("Deal access queue (1)", html)
        self.assertIn("Back from snooze", html)

    def test_resnooze_clears_marker(self):
        q = {"items": {"sue@z.com": item("sue@z.com", "305", first_at=NOW - 40 * DAY,
                                         snoozed_at=iso(NOW - 31 * DAY), snoozed_until=iso(NOW - DAY))},
             "declined": {}}
        s3 = store(q)
        post(s3, "snooze", "sue@z.com", Api())
        html = render(s3, NOW + 60)
        self.assertIn("Deal access queue (0)", html)
        self.assertNotIn("Back from snooze", html)

    def test_wake_clears_it(self):
        q = {"items": {"sue@z.com": item("sue@z.com", "305", snoozed_at=iso(NOW - DAY),
                                         snoozed_until=iso(NOW + 29 * DAY))}, "declined": {"d@z.com": "x"}}
        s3, api, ses = store(q), Api(), SES()
        r = post(s3, "wake", "sue@z.com", api, ses=ses)
        self.assertEqual(r["statusCode"], 303)
        self.assertTrue(r["headers"]["Location"].endswith("#access-queue"))
        it = queue(s3)["items"]["sue@z.com"]
        self.assertNotIn("snoozed_until", it)
        self.assertNotIn("snoozed_at", it)
        self.assertEqual(queue(s3)["declined"], {"d@z.com": "x"})
        html = render(s3)
        self.assertIn("Deal access queue (1)", html)
        self.assertNotIn("Snoozed (", html)
        self.assertNotIn("Back from snooze", html)
        self.assertEqual(api.calls, [])
        self.assertEqual(ses.sent, [])

    def test_snooze_and_wake_never_call_pipeline_or_ses(self):
        s3 = store({"items": {"hal@z.com": item("hal@z.com", "302")}, "declined": {}})
        ses = SES()
        with mock.patch.object(lf, "_daq_put_level", side_effect=AssertionError("no Pipeline PUT")), \
                mock.patch.object(lf, "_daq_ses_send", side_effect=AssertionError("no SES")):
            for act in ("snooze", "wake", "snooze"):
                self.assertEqual(post(s3, act, "hal@z.com", Api(), ses=ses)["statusCode"], 303)
        self.assertEqual(ses.sent, [])
        self.assertNotIn("hal@z.com", queue(s3)["declined"])

    def test_snoozed_item_that_now_clears_is_dropped(self):
        people = {"people": [{"id": 310, "full_name": "Cleo Clear", "email": "cleo@z.com",
                              "custom_fields": {"custom_label_3923758": [7162165]}}]}
        s3 = store({"items": {"cleo@z.com": item("cleo@z.com", "310", snoozed_at=iso(NOW - DAY),
                                                  snoozed_until=iso(NOW + 29 * DAY))}, "declined": {}})
        s3.objects[(B, "syndicate-dash/people-slim.json")] = json.dumps(people).encode()
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        self.assertEqual(render(s3), "")
        self.assertEqual(queue(s3)["items"], {})
        self.assertEqual(queue(s3)["declined"], {})


class JunkCleanup(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})

    def test_drops_only_no_name_not_in_crm_over_14_days(self):
        q = {"items": {
            "junk@z.com": item("junk@z.com", first_at=NOW - 15 * DAY, last_at=NOW - DAY),
            "junkph@z.com": item("junkph@z.com", first_at=NOW - 20 * DAY, first_name="n/a", last_name="-"),
            "young@z.com": item("young@z.com", first_at=NOW - 13 * DAY),
            "named@z.com": item("named@z.com", first_at=NOW - 30 * DAY, first_name="Nia", last_name="Named"),
            "hal@z.com": item("hal@z.com", "302", first_at=NOW - 30 * DAY),
            "saved@z.com": item("saved@z.com", "999", first_at=NOW - 30 * DAY)},
            "declined": {"d@z.com": "x"}, "auto_approved": {"a@b.com": {"auto_approved_at": iso(NOW)}}}
        s3 = store(q)
        out = []
        with mock.patch("builtins.print", side_effect=lambda *a, **k: out.append(" ".join(map(str, a)))):
            html = render(s3)
        saved = queue(s3)
        self.assertEqual(sorted(saved["items"]),
                         ["hal@z.com", "named@z.com", "saved@z.com", "young@z.com"])
        self.assertEqual(saved["declined"], {"d@z.com": "x"})
        self.assertEqual(saved["auto_approved"], q["auto_approved"])
        self.assertIn("Deal access queue (4)", html)
        log = "\n".join(out)
        self.assertIn("removed 2 item(s)", log)
        self.assertNotIn("junk@z.com", log)
        self.assertNotIn("junkph", log)

    def test_fallback_to_last_at(self):
        it = item("old@z.com", first_at=NOW - 20 * DAY)
        it.pop("first_at")
        s3 = store({"items": {"old@z.com": it, "hal@z.com": item("hal@z.com", "302")}, "declined": {}})
        render(s3)
        self.assertEqual(sorted(queue(s3)["items"]), ["hal@z.com"])

    def test_skipped_when_people_index_unreadable(self):
        s3 = store({"items": {"junk@z.com": item("junk@z.com", first_at=NOW - 30 * DAY)}, "declined": {}})
        del s3.objects[(B, "syndicate-dash/people-slim.json")]
        render(s3)
        self.assertIn("junk@z.com", queue(s3)["items"])


if __name__ == "__main__":
    unittest.main()
