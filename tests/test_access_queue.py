"""Deal access queue on the online brief: render, Approve, Decline. Fake S3 and
Pipeline; no AWS, no live Pipeline write, no email."""
import base64
import json
import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock
from urllib.parse import urlencode

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import FakeS3, lf  # noqa: E402

B = "full-pipeline-cache"
Q = "deal-gate/queue.json"
A = "deal-gate/approved.json"
SLIM = "syndicate-dash/people-slim.json"
KEY = "test-brief-key"
NOW = 1_900_000_000.0
PEOPLE = {"people": [
    {"id": 302, "first_name": "Hal", "last_name": "Hold", "email": "hal@z.com",
     "company": {"name": "Hold Co"}, "custom_fields": {"custom_label_3923758": 7161646}},
    {"id": 305, "full_name": "Sue Self", "email": "sue@z.com", "custom_fields": {"custom_label_3923758": [7223459]}},
]}


class S3(FakeS3):
    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise Exception("NoSuchKey")
        return {"ETag": '"%d"' % len(self.objects[(Bucket, Key)])}


def store(queue=None, approved=None):
    objs = {(B, SLIM): json.dumps(PEOPLE).encode()}
    if queue is not None:
        objs[(B, Q)] = json.dumps(queue).encode()
    if approved is not None:
        objs[(B, A)] = json.dumps(approved).encode()
    return S3(objs)


QUEUE = {"items": {
    "hal@z.com": {"email": "hal@z.com", "person_id": "302", "reason": "signup",
                  "first_at": "2030-03-17T10:00:00+00:00", "last_at": "2030-03-17T10:00:00+00:00"},
    "sue@z.com": {"email": "sue@z.com", "person_id": "305", "reason": "self-confirmed",
                  "first_at": "2030-03-17T11:00:00+00:00", "last_at": "2030-03-17T11:00:00+00:00"},
    "new@z.com": {"email": "new@z.com", "person_id": None, "reason": "signup",
                  "first_at": "2030-03-17T12:00:00+00:00", "last_at": "2030-03-17T12:00:00+00:00"}},
    "declined": {}}


class SES:
    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def send_email(self, **kw):
        if self.fail:
            raise RuntimeError("MessageRejected")
        self.sent.append(kw)
        return {"MessageId": "x"}


def post(s3, act, email, api, b64=False, ses=None):
    body = urlencode({"act": act, "email": email})
    ev = {"body": base64.b64encode(body.encode()).decode() if b64 else body, "isBase64Encoded": b64}
    with mock.patch.object(lf, "call_pipeline_api", api), \
            mock.patch.object(lf.boto3, "client", side_effect=AssertionError("no real AWS client")):
        return lf._handle_access_queue_post(ev, s3=s3, jwt="jwt", now=NOW, ses=ses if ses is not None else SES())


class Api:
    def __init__(self, status=200):
        self.calls, self.status = [], status

    def __call__(self, method, endpoint, payload=None, jwt=None, timeout=15):
        self.calls.append((method, endpoint, payload))
        return {"status": self.status, "data": {}}


class AccessQueue(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); self.log = p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def q(self, s3):
        return json.loads(s3.objects[(B, Q)])

    def test_hidden_when_empty_or_missing(self):
        self.assertEqual(lf._render_access_queue_section(store()), "")
        self.assertEqual(lf._render_access_queue_section(store({"items": {}, "declined": {}})), "")

    def test_rows_and_post_forms(self):
        html = lf._render_access_queue_section(store(QUEUE))
        self.assertIn("Deal access queue (3)", html)
        for s in ("Hal Hold", "Hold Co", "hal@z.com", "Hold: Screen for Substantive",
                  "Sue Self", "Self-Confirmed Accredited", "2030-03-17",
                  "https://app.pipelinecrm.com/people/302", "not in CRM yet"):
            self.assertIn(s, html)
        self.assertEqual(html.count('method="post"'), 9)          # (2 + 2 + Decline only for new@z.com) + Snooze each + bell pop-up
        self.assertEqual(html.count(">Approve<"), 2)
        self.assertNotIn("<a href=\"?view=access-queue", html)     # never GET links
        self.assertIn('action="?view=access-queue&amp;key=test-brief-key"', html)

    def test_approve_puts_substantive_then_approved_json(self):
        s3, api = store(QUEUE), Api()
        r = post(s3, "approve", "hal@z.com", api, b64=True)
        self.assertEqual(r["statusCode"], 303)
        self.assertEqual(api.calls, [("PUT", "/people/302.json",
                                      {"person": {"custom_fields": {"custom_label_3923758": 7162165}}})])
        self.assertIn("302", json.loads(s3.objects[(B, A)]))
        self.assertNotIn("hal@z.com", self.q(s3)["items"])
        self.assertEqual(set(self.q(s3)["items"]), {"sue@z.com", "new@z.com"})

    def test_approve_pipeline_failure_changes_nothing(self):
        s3, api = store(QUEUE), Api(status=422)
        r = post(s3, "approve", "hal@z.com", api)
        self.assertIn("Nothing changed", r["body"])
        self.assertEqual(s3.puts, [])

    def test_approve_refused_without_crm_record(self):
        s3, api = store(QUEUE), Api()
        r = post(s3, "approve", "new@z.com", api)
        self.assertIn("not in the CRM yet", r["body"])
        self.assertEqual((api.calls, s3.puts), ([], []))

    def test_decline_sets_hold_and_records_declined(self):
        s3, api = store(QUEUE), Api()
        r = post(s3, "decline", "sue@z.com", api)
        self.assertEqual(r["statusCode"], 303)
        self.assertEqual(api.calls[0][2], {"person": {"custom_fields": {"custom_label_3923758": 7161646}}})
        q = self.q(s3)
        self.assertNotIn("sue@z.com", q["items"])
        self.assertIn("sue@z.com", q["declined"])
        self.assertNotIn((B, A), s3.objects)

    def test_decline_without_crm_record_skips_pipeline(self):
        s3, api = store(QUEUE), Api()
        post(s3, "decline", "new@z.com", api)
        self.assertEqual(api.calls, [])
        self.assertIn("new@z.com", self.q(s3)["declined"])

    def test_approved_json_pruned_and_appended(self):
        old = datetime.fromtimestamp(NOW - 30 * 86400, timezone.utc).isoformat()
        s3 = store(QUEUE, approved={"999": old, "305": datetime.fromtimestamp(NOW - 3600, timezone.utc).isoformat()})
        post(s3, "approve", "hal@z.com", Api())
        self.assertEqual(set(json.loads(s3.objects[(B, A)])), {"305", "302"})

    def test_unknown_action_and_missing_item(self):
        s3, api = store(QUEUE), Api()
        self.assertIn("unknown request", post(s3, "delete", "hal@z.com", api)["body"])
        self.assertIn("no longer in the queue", post(s3, "approve", "zzz@z.com", api)["body"])
        self.assertEqual((api.calls, s3.puts), ([], []))

    def test_route_is_post_only_behind_key(self):
        ev = {"queryStringParameters": {"view": "access-queue", "key": "wrong"},
              "requestContext": {"http": {"method": "POST"}}, "body": "act=approve&email=hal%40z.com"}
        with mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}):
            self.assertEqual(lf.handle_http_request(ev)["statusCode"], 403)
        with mock.patch.object(lf, "_handle_access_queue_post", return_value={"statusCode": 303}) as h:
            ev["queryStringParameters"]["key"] = KEY
            self.assertEqual(lf.handle_http_request(ev)["statusCode"], 303)
            h.assert_called_once()

    def test_logs_never_contain_emails(self):
        s3 = store(QUEUE)
        post(s3, "approve", "hal@z.com", Api())
        post(s3, "decline", "sue@z.com", Api(status=500))
        logged = " ".join(str(c) for c in self.log.call_args_list)
        self.assertNotIn("@z.com", logged)


if __name__ == "__main__":
    unittest.main()


class QueueDetailsColumns(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def test_form_columns_and_name_precedence(self):
        people = {"people": PEOPLE["people"] + [
            {"id": 310, "first_name": ".", "last_name": "(unverified)", "email": "dot@z.com", "custom_fields": {}}]}
        q = {"items": {
            "hal@z.com": {"email": "hal@z.com", "person_id": "302", "reason": "self-confirmed",
                          "first_name": "Harry", "last_name": "H", "country": "Canada", "employer": "<b>Hold Co</b>",
                          "accredited": "yes", "details_at": "2030-03-17T10:00:00+00:00", "from": "/deal/9?x=1",
                          "first_at": "2030-03-17T10:00:00+00:00", "last_at": "2030-03-17T10:00:00+00:00"},
            "dot@z.com": {"email": "dot@z.com", "person_id": "310", "reason": "signup", "first_name": "Dee",
                          "last_name": "Dot", "country": "France", "accredited": "unsure", "from": "/",
                          "first_at": "2030-03-17T11:00:00+00:00", "last_at": "2030-03-17T11:00:00+00:00"},
            "new@z.com": {"email": "new@z.com", "person_id": None, "reason": "signup", "first_name": "Nia",
                          "last_name": "New", "country": "Japan",
                          "first_at": "2030-03-17T12:00:00+00:00", "last_at": "2030-03-17T12:00:00+00:00"},
            "old@z.com": {"email": "old@z.com", "person_id": None, "reason": "signup",
                          "first_at": "2030-03-17T09:00:00+00:00", "last_at": "2030-03-17T09:00:00+00:00"}},
            "declined": {}}
        s3 = S3({(B, SLIM): json.dumps(people).encode(), (B, Q): json.dumps(q).encode()})
        html = lf._render_access_queue_section(s3)
        for h in ("Person", "Status", "Details", "Requested"):
            self.assertIn(f">{h}</th>", html)
        self.assertIn(">Hal Hold</a>", html)               # real Pipeline name wins over "Harry H"
        self.assertNotIn("Harry", html)
        self.assertIn(">Dee Dot</a>", html)                # placeholder Pipeline name -> form name
        self.assertIn('<div style="">Nia New</div>', html)  # not in CRM: form name
        self.assertIn('<div style="">(no name)</div>', html)  # no form, no CRM
        for s in ("Canada", "France", "Japan", "Accredited: Yes<", "Accredited: Not sure<", "&lt;b&gt;Hold Co&lt;/b&gt;",
                  'href="https://trades.graciagroup.com/deal/9?x=1"', ">From /deal/9?x=1</a>"):
            self.assertIn(s, html)
        self.assertNotIn("<b>Hold Co</b>", html)
        self.assertEqual(html.count(">Approve<"), 2)        # hal, dot (CRM records); approve/decline unchanged


class ApprovalEmail(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); self.log = p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def queue(self, frm="/deal/9?v=tok&key=k", first="Harry"):
        q = json.loads(json.dumps(QUEUE))
        q["items"]["hal@z.com"].update({"first_name": first, "from": frm,
                                        "linkedin": "https://www.linkedin.com/in/hal"})
        return q

    def test_sent_once_with_right_link(self):
        s3, ses = store(self.queue()), SES()
        r = post(s3, "approve", "hal@z.com", Api(), ses=ses)
        self.assertEqual(r["statusCode"], 303)
        self.assertEqual(len(ses.sent), 1)
        m = ses.sent[0]
        self.assertEqual(m["Destination"], {"ToAddresses": ["hal@z.com"], "BccAddresses": lf.TO_ADDRS})
        self.assertEqual(m["Source"], lf.MAILER_FROM)
        self.assertEqual(m["ReplyToAddresses"], ["cgracia@rainmakersecurities.com"])
        self.assertEqual(m["Message"]["Subject"]["Data"], "Your access is approved")
        self.assertEqual(m["Message"]["Body"]["Text"]["Data"],
                         "Hi Harry,\n\nYour access to deal terms at Gracia Group is approved.\n\n"
                         "View the deal: https://trades.graciagroup.com/deal/9\n\n"
                         "If I can help with anything, just reply to this email.\n\n" + lf.DAQ_SIGNATURE_TEXT)
        self.assertIn('href="https://trades.graciagroup.com/deal/9"', m["Message"]["Body"]["Html"]["Data"])
        r = post(s3, "approve", "hal@z.com", Api(), ses=ses)       # same approval again: item gone
        self.assertIn("no longer in the queue", r["body"])
        self.assertEqual(len(ses.sent), 1)

    def test_link_falls_back_to_site_root_and_hello(self):
        for frm, want in (("/", "https://trades.graciagroup.com/"), ("/?view=x&sso=abc", "https://trades.graciagroup.com/"),
                          ("https://evil.example/deal/9", "https://trades.graciagroup.com/"),
                          ("/deal/9/", "https://trades.graciagroup.com/deal/9"), ("/deal/abc", "https://trades.graciagroup.com/"),
                          (None, "https://trades.graciagroup.com/")):
            self.assertEqual(lf._daq_return_link(frm), want, frm)
        q = self.queue(first="")
        q["items"]["hal@z.com"]["first_name"] = ""
        s3, ses = store(q), SES()
        post(s3, "approve", "hal@z.com", Api(), ses=ses)
        self.assertTrue(ses.sent[0]["Message"]["Body"]["Text"]["Data"].startswith("Hi Hal,"))  # Pipeline first name
        q["items"]["new2@z.com"] = {"email": "new2@z.com", "person_id": None}
        self.assertTrue(lf._daq_send_approval_email(ses, "x@z.com", "", "/"))
        self.assertTrue(ses.sent[-1]["Message"]["Body"]["Text"]["Data"].startswith("Hello,"))

    def test_not_sent_on_decline_or_failed_pipeline_write(self):
        ses = SES()
        post(store(self.queue()), "decline", "hal@z.com", Api(), ses=ses)
        r = post(store(self.queue()), "approve", "hal@z.com", Api(status=500), ses=ses)
        self.assertIn("Nothing changed", r["body"])
        self.assertEqual(ses.sent, [])

    def test_approval_succeeds_when_send_fails(self):
        s3 = store(self.queue())
        r = post(s3, "approve", "hal@z.com", Api(), ses=SES(fail=True))
        self.assertIn("Approved. The approval email could not be sent.", r["body"])
        self.assertIn("302", json.loads(s3.objects[(B, A)]))
        self.assertNotIn("hal@z.com", json.loads(s3.objects[(B, Q)])["items"])
        logged = " ".join(str(c) for c in self.log.call_args_list)
        self.assertIn("approval email failed", logged)
        for pii in ("hal@z.com", "Harry", "Hal"):
            self.assertNotIn(pii, logged)

    def test_linkedin_column(self):
        q = self.queue()
        q["items"]["sue@z.com"]["linkedin"] = "javascript:alert(1)"
        html = lf._render_access_queue_section(store(q))
        self.assertIn('<a href="https://www.linkedin.com/in/hal" target="_blank" rel="noopener noreferrer"', html)
        self.assertEqual(html.count(">LinkedIn</a>"), 1)
        self.assertNotIn("javascript:", html)
        self.assertIn("emails the person a link back to the deal. Decline sets Hold and sends nothing.", html)


class CatchUp(unittest.TestCase):
    """Form details saved before the person existed: link and fill names once."""
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        lf._daq_live_tried.clear()
        p = mock.patch("builtins.print"); self.log = p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)
        self.calls = []
        self.live_entries = [{"id": 888, "email": "Nia@Z.com"}]
        self.person = {"first_name": "", "last_name": "Unknown"}

    def api(self, method, endpoint, payload=None, jwt=None, timeout=15):
        self.calls.append((method, endpoint, payload, timeout))
        if endpoint.startswith("/people.json?"):
            return {"status": 200, "data": {"entries": self.live_entries}}
        if method == "GET":
            return {"status": 200, "data": dict(self.person)}
        return {"status": 200, "data": {}}

    def store(self, extra_people=()):
        q = {"items": {"nia@z.com": {"email": "nia@z.com", "person_id": None, "reason": "signup",
                                     "first_name": "Nia", "last_name": "New", "country": "Japan",
                                     "accredited": "yes", "details_at": "2030-03-17T10:00:00+00:00",
                                     "from": "/deal/9", "first_at": "2030-03-17T10:00:00+00:00",
                                     "last_at": "2030-03-17T10:00:00+00:00"}}, "declined": {}}
        people = {"people": PEOPLE["people"] + list(extra_people)}
        return S3({(B, SLIM): json.dumps(people).encode(), (B, Q): json.dumps(q).encode()})

    def render(self, s3, now=NOW):
        with mock.patch.object(lf, "call_pipeline_api", self.api):
            return lf._render_access_queue_section(s3, now=now, jwt="jwt")

    def item(self, s3):
        return json.loads(s3.objects[(B, Q)])["items"]["nia@z.com"]

    def writes(self):
        return [c for c in self.calls if c[0] != "GET"]

    def test_live_match_links_and_fills_names_once(self):
        s3 = self.store()
        html = self.render(s3)
        self.assertIn('href="https://app.pipelinecrm.com/people/888"', html)
        self.assertIn(">Nia New</a>", html)
        it = self.item(s3)
        self.assertEqual(it["person_id"], "888")
        self.assertTrue(it["names_synced_at"])
        self.assertEqual(self.writes(), [("PUT", "/people/888.json",
                                          {"person": {"first_name": "Nia", "last_name": "New"}}, 3)])
        lookup = [c for c in self.calls if c[1].startswith("/people.json?")][0]
        self.assertIn("conditions[email]=nia%40z.com", lookup[1])
        self.assertEqual(lookup[3], 3)
        self.calls.clear()
        self.render(s3, now=NOW + 3600)                       # later renders: no lookup, no write
        self.assertEqual(self.calls, [])

    def test_snapshot_match_no_live_lookup(self):
        s3 = self.store([{"id": 401, "first_name": ".", "email": "nia@z.com", "custom_fields": {}}])
        self.render(s3)
        self.assertFalse([c for c in self.calls if c[1].startswith("/people.json?")])
        self.assertEqual(self.item(s3)["person_id"], "401")
        self.assertEqual(self.writes()[0][1], "/people/401.json")

    def test_real_name_never_overwritten(self):
        self.person = {"first_name": "Nadia", "last_name": "Newman"}
        s3 = self.store()
        self.render(s3)
        self.assertEqual(self.writes(), [])
        self.assertTrue(self.item(s3)["names_synced_at"])      # marked done; never retried

    def test_not_found_throttled_and_never_creates(self):
        self.live_entries = [{"id": 5, "email": "nia@z.com.evil"}]
        s3 = self.store()
        self.render(s3)
        self.render(s3, now=NOW + 300)                        # within 10 min: no second lookup
        self.assertEqual(len([c for c in self.calls if c[1].startswith("/people.json?")]), 1)
        self.render(s3, now=NOW + 601)
        self.assertEqual(len([c for c in self.calls if c[1].startswith("/people.json?")]), 2)
        self.assertEqual(self.writes(), [])                  # no POST /people, no PUT
        self.assertIsNone(self.item(s3)["person_id"])

    def test_lookup_failure_is_soft(self):
        def boom(*a, **k):
            raise TimeoutError()
        s3 = self.store()
        with mock.patch.object(lf, "call_pipeline_api", boom):
            html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        self.assertIn("Deal access queue (1)", html)
        self.assertIn("not in CRM yet", html)
        logged = " ".join(str(c) for c in self.log.call_args_list)
        self.assertNotIn("nia@z.com", logged)
        self.assertNotIn("Nia", logged)


class EmailSlotsAndClearedItems(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        lf._daq_live_tried.clear()
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)
        self.people = {"people": [
            {"id": 501, "first_name": "Cleo", "last_name": "Client", "email": "work@c.com", "email2": "Cleo2@C.com",
             "custom_fields": {"custom_label_3923758": 7162165}},              # Substantive via email2
            {"id": 502, "full_name": "Hope Home", "email": "w@h.com", "home_email": " Hope@Home.com",
             "custom_fields": {"custom_label_3923758": [6950564]}},            # QP via home_email
            {"id": 503, "full_name": "Pat Pending", "email": "p@p.com", "email2": "pat2@p.com",
             "custom_fields": {"custom_label_3923758": 7161646}},              # Hold via email2
            {"id": 504, "full_name": "Mix", "email": "mix@m.com",
             "custom_fields": {"custom_label_3923758": [7162165, 7161646]}}]}  # Substantive + Hold: not cleared
        self.q = {"items": {e: {"email": e, "person_id": None, "reason": "signup",
                                "first_at": "2030-03-17T10:00:00+00:00", "last_at": "2030-03-17T10:00:00+00:00"}
                            for e in ("cleo2@c.com", "hope@home.com", "pat2@p.com", "mix@m.com")},
                  "declined": {}}

    def s3(self):
        return S3({(B, SLIM): json.dumps(self.people).encode(), (B, Q): json.dumps(self.q).encode()})

    def test_three_slots_indexed(self):
        by_email, _ = lf._daq_people(self.s3())
        for e, pid in (("work@c.com", "501"), ("cleo2@c.com", "501"), ("hope@home.com", "502"), ("pat2@p.com", "503")):
            self.assertEqual(by_email.get(e), [pid], e)

    def test_cleared_items_removed_silently_and_never_declinable(self):
        s3, api = self.s3(), Api()
        with mock.patch.object(lf, "call_pipeline_api", api):
            html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        self.assertIn("Deal access queue (2)", html)
        for gone in ("cleo2@c.com", "hope@home.com", "Cleo", "Hope"):
            self.assertNotIn(gone, html)
        self.assertIn("pat2@p.com", html)
        self.assertIn("mix@m.com", html)                     # Hold beats Substantive: still pending
        q = json.loads(s3.objects[(B, Q)])
        self.assertEqual(set(q["items"]), {"pat2@p.com", "mix@m.com"})
        self.assertEqual(q["declined"], {})                 # not declined
        self.assertEqual(api.calls, [])                     # no Pipeline write

    def test_pending_via_email2_shows_approve(self):
        html = lf._render_access_queue_section(self.s3(), now=NOW, jwt="jwt")
        row = html.split("pat2@p.com", 1)[1].split("</tr>", 1)[0]
        self.assertIn(">Approve<", row)
        self.assertIn(">Decline<", row)
        self.assertIn("Hold: Screen for Substantive", html.split("pat2@p.com", 1)[1].split("</tr>", 1)[0])

    def test_post_decline_refused_for_cleared_person(self):
        s3, api, ses = self.s3(), Api(), SES()
        r = post(s3, "decline", "cleo2@c.com", api, ses=ses)
        self.assertIn("Nothing changed: this person already has access.", r["body"])
        self.assertEqual((api.calls, ses.sent), ([], []))
        q = json.loads(s3.objects[(B, Q)])
        self.assertNotIn("cleo2@c.com", q["items"])
        self.assertNotIn("cleo2@c.com", q["declined"])

    def test_post_approve_via_email2_uses_matched_person(self):
        s3, api, ses = self.s3(), Api(), SES()
        r = post(s3, "approve", "pat2@p.com", api, ses=ses)
        self.assertEqual(r["statusCode"], 303)
        self.assertEqual(api.calls[0][1], "/people/503.json")
        self.assertEqual(ses.sent[0]["Destination"]["ToAddresses"], ["pat2@p.com"])


class IntermediaryItems(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        lf._daq_live_tried.clear()
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def test_never_shown_and_section_preserved(self):
        q = json.loads(json.dumps(QUEUE))
        q["items"]["bro@k.com"] = {"email": "bro@k.com", "accredited": "intermediary", "reason": "intermediary",
                                   "first_at": "2030-03-17T10:00:00+00:00", "last_at": "2030-03-17T10:00:00+00:00"}
        q["intermediaries"] = {"ib@k.com": {"email": "ib@k.com", "accredited": "intermediary"}}
        s3 = store(q)
        html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        self.assertIn("Deal access queue (3)", html)
        self.assertNotIn("bro@k.com", html)
        self.assertNotIn("ib@k.com", html)
        post(s3, "approve", "hal@z.com", Api())
        post(s3, "decline", "sue@z.com", Api())
        self.assertEqual(json.loads(s3.objects[(B, Q)])["intermediaries"],
                         {"ib@k.com": {"email": "ib@k.com", "accredited": "intermediary"}})


class FiveColumnLayoutAndBrokers(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        lf._daq_live_tried.clear()
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)
        self.people = {"people": PEOPLE["people"] + [
            {"id": 701, "full_name": "Bo Broker", "email": "bo@k.com", "company": {"name": "Brokerage LLC"},
             "custom_fields": {"custom_label_3759163": [6888332], "custom_label_3923758": 7161646}},
            {"id": 702, "full_name": "Reg Partner", "email": "reg@k.com",
             "custom_fields": {"custom_label_3759163": 6577160, "custom_label_4011837": 7218528}},
            {"id": 703, "full_name": "Nat Natural", "email": "nat@k.com",
             "custom_fields": {"custom_label_3759163": 6484810, "custom_label_3923758": 7161646}}]}

    def s3(self, items):
        q = {"items": {e: dict({"email": e, "person_id": None, "reason": "signup",
                                "first_at": "2030-03-17T10:00:00+00:00", "last_at": "2030-03-17T10:00:00+00:00"}, **x)
                       for e, x in items.items()}, "declined": {}}
        return S3({(B, SLIM): json.dumps(self.people).encode(), (B, Q): json.dumps(q).encode()})

    def row(self, html, email):
        return html.split(email, 1)[1].split("</tr>", 1)[0] if email in html else ""

    def test_five_columns_all_fields(self):
        html = lf._render_access_queue_section(self.s3({"hal@z.com": {
            "first_name": "Hal", "country": "Canada", "employer": "Hold Co", "accredited": "yes",
            "linkedin": "https://www.linkedin.com/in/hal", "from": "/deal/9", "details_at": "x", "person_id": "302"}}),
            now=NOW, jwt="jwt")
        self.assertIn('<table style="width:100%; border-collapse:collapse; table-layout:fixed;"><colgroup>', html)
        self.assertEqual(html.count("<th "), 5)
        self.assertEqual(html.count("<col "), 5)
        self.assertNotIn(">Reason</th>", html)
        tr = html.split("</th></tr>", 1)[1].split("</tr>", 1)[0]
        self.assertEqual(tr.count("<td "), 5)
        for s in (">Hal Hold</a></div>", "Hold Co</div>", "hal@z.com</div>", "Hold: Screen for Substantive",
                  "Accredited: Yes", "Canada", ">LinkedIn</a>", '<div style="white-space:nowrap;">2030-03-17</div>',
                  ">From /deal/9</a>", ">Approve<", ">Decline<"):
            self.assertIn(s, tr)
        self.assertIn("overflow-wrap:anywhere", tr)
        self.assertIn('title="Ask for more information"', tr)          # bell, then Approve + Decline side by side
        self.assertIn("&#128276;</button><form", tr)

    def test_five_columns_no_fields(self):
        html = lf._render_access_queue_section(self.s3({"ghost@z.com": {}}), now=NOW, jwt="jwt")
        tr = html.split("</th></tr>", 1)[1].split("</tr>", 1)[0]
        self.assertEqual(tr.count("<td "), 5)
        self.assertNotIn("—", tr)
        self.assertNotIn("Accredited:", tr)
        tr_no_bell = tr.split('<button type="button" class="daq-bell"', 1)[0]
        self.assertNotIn("LinkedIn", tr_no_bell)
        self.assertNotIn("From ", tr_no_bell)
        self.assertIn(">Decline<", tr)
        self.assertNotIn(">Approve<", tr)

    def test_broker_shows_remove_not_approve(self):
        html = lf._render_access_queue_section(self.s3({"bo@k.com": {}, "nat@k.com": {}}), now=NOW, jwt="jwt")
        bo = self.row(html, "bo@k.com")
        self.assertIn("Intermediary: Partner Desk", bo)
        self.assertIn(">Remove<", bo)
        self.assertNotIn(">Approve<", bo)
        self.assertNotIn(">Decline<", bo)
        nat = self.row(html, "nat@k.com")                                 # Natural Person: normal investor row
        self.assertIn(">Approve<", nat)
        self.assertNotIn("Intermediary", nat)

    def test_approve_refused_and_remove_silent(self):
        s3, api, ses = self.s3({"bo@k.com": {}}), Api(), SES()
        r = post(s3, "approve", "bo@k.com", api, ses=ses)
        self.assertIn("Nothing changed: intermediaries get access through the Partner Desk.", r["body"])
        self.assertIn("bo@k.com", json.loads(s3.objects[(B, Q)])["items"])
        r = post(s3, "remove", "bo@k.com", api, ses=ses)
        self.assertEqual(r["statusCode"], 303)
        q = json.loads(s3.objects[(B, Q)])
        self.assertNotIn("bo@k.com", q["items"])
        self.assertEqual(q["declined"], {})
        self.assertEqual((api.calls, ses.sent), ([], []))
        s3 = self.s3({"hal@z.com": {"person_id": "302"}})
        self.assertIn("unknown request", post(s3, "remove", "hal@z.com", Api())["body"])   # not a broker

    def test_partner_registered_broker_auto_removed(self):
        s3, api = self.s3({"reg@k.com": {}, "hal@z.com": {"person_id": "302"}}), Api()
        with mock.patch.object(lf, "call_pipeline_api", api):
            html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        self.assertNotIn("reg@k.com", html)
        q = json.loads(s3.objects[(B, Q)])
        self.assertNotIn("reg@k.com", q["items"])
        self.assertEqual(q["declined"], {})
        self.assertEqual(api.calls, [])


class PartnerDeskInvite(unittest.TestCase):
    """Bell + pop-up on intermediary rows; POST act=invite sends the Partner Desk invitation."""
    BODY = ("Thanks for registering. Brokers, advisers and finders see our deal terms through the Partner Desk, "
            "where you can choose how you'd like to work with us:\n"
            "https://trades.graciagroup.com/?view=partner-desk\n\n"
            "If I can help with anything, just reply to this email.\n\nChad Gracia\n")

    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        lf._daq_live_tried.clear()
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)
        self.people = {"people": PEOPLE["people"] + [
            {"id": 701, "first_name": "Bo", "full_name": "Bo Broker", "email": "bo@k.com",
             "custom_fields": {"custom_label_3759163": [6888332], "custom_label_3923758": 7161646}},
            {"id": 704, "first_name": "", "full_name": "Unknown", "email": "fin@k.com",
             "custom_fields": {"custom_label_3759163": 6888333}}]}

    def s3(self, items, extra=None):
        q = {"items": {e: dict({"email": e, "person_id": None, "reason": "signup",
                                "first_at": "2030-03-17T10:00:00+00:00", "last_at": "2030-03-17T10:00:00+00:00"}, **x)
                       for e, x in items.items()},
             "declined": {"old@z.com": "2030-01-01T00:00:00+00:00"},
             "intermediaries": {"i@k.com": {"email": "i@k.com", "reason": "intermediary"}}}
        q.update(extra or {})
        return S3({(B, SLIM): json.dumps(self.people).encode(), (B, Q): json.dumps(q).encode()})

    def queue(self, s3):
        return json.loads(s3.objects[(B, Q)])

    def sent_text(self, hello):
        return lf._daq_strip_signoff(hello + "\n\n" + self.BODY) + "\n\n" + lf.DAQ_SIGNATURE_TEXT

    def row(self, html, email):
        return html.split(email, 1)[1].split("</tr>", 1)[0] if email in html else ""

    def test_bell_only_on_intermediary_rows(self):
        html = lf._render_access_queue_section(self.s3({"bo@k.com": {}, "hal@z.com": {"person_id": "302"}}),
                                               now=NOW, jwt="jwt")
        bo, hal = self.row(html, "bo@k.com"), self.row(html, "hal@z.com")
        self.assertIn('title="Invite to the Partner Desk"', bo)
        self.assertLess(bo.index("daq-bell"), bo.index(">Remove<"))
        self.assertNotIn('title="Invite to the Partner Desk"', hal)
        self.assertIn('data-act="ask"', hal)                         # investor rows get the ask bell
        self.assertNotIn('data-act="ask"', bo)
        self.assertEqual(html.count('class="daq-bell"'), 2)
        self.assertIn('id="daq-invite-modal"', html)
        for bad in ("alert(", "confirm(", "prompt("):
            self.assertNotIn(bad, html)
        modal = html.split('id="daq-invite-modal"', 1)[1]
        self.assertIn('method="post"', modal)
        self.assertIn('name="act" id="daq-invite-act" value="invite"', modal)
        self.assertIn(">Send<", modal)
        self.assertIn(">Cancel<", modal)

    def test_modal_for_investor_ask_bell(self):
        html = lf._render_access_queue_section(self.s3({"hal@z.com": {"person_id": "302"}}), now=NOW, jwt="jwt")
        self.assertIn("daq-invite-modal", html)
        self.assertNotIn('title="Invite to the Partner Desk"', html)

    def test_preview_equals_sent_text(self):
        s3 = self.s3({"bo@k.com": {"first_name": "Robert"}})
        html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        from html import unescape
        bell = self.row(html, "bo@k.com").split('class="daq-bell"', 1)[1]
        shown_body = unescape(bell.split('data-body="', 1)[1].split('"', 1)[0])
        shown_subj = unescape(bell.split('data-subject="', 1)[1].split('"', 1)[0])
        ses = SES()
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        post(s3, "invite", "bo@k.com", Api(), ses=ses)
        msg = ses.sent[0]["Message"]
        self.assertTrue(shown_body.endswith("\n\nChad Gracia\n"))
        self.assertEqual(lf._daq_strip_signoff(shown_body) + "\n\n" + lf.DAQ_SIGNATURE_TEXT,
                         msg["Body"]["Text"]["Data"])
        self.assertIn("Your signature and the RMS disclosure are added automatically.",
                      html.split('id="daq-invite-modal"', 1)[1])
        self.assertEqual(shown_subj, msg["Subject"]["Data"])

    def test_one_send_right_recipient_subject_body(self):
        s3, ses, api = self.s3({"bo@k.com": {"first_name": "Robert"}, "hal@z.com": {"person_id": "302"}}), SES(), Api()
        r = post(s3, "invite", "bo@k.com", api, ses=ses)
        self.assertIn("Invitation sent.", r["body"])
        self.assertEqual(len(ses.sent), 1)
        kw = ses.sent[0]
        self.assertEqual(kw["Destination"]["ToAddresses"], ["bo@k.com"])
        self.assertEqual(kw["Destination"]["BccAddresses"], list(lf.TO_ADDRS))
        self.assertEqual(kw["Source"], lf.MAILER_FROM)
        self.assertEqual(kw["ReplyToAddresses"], ["cgracia@rainmakersecurities.com"])
        self.assertEqual(kw["Message"]["Subject"]["Data"], "Access to Gracia Group deal terms")
        self.assertEqual(kw["Message"]["Body"]["Text"]["Data"], self.sent_text("Hi Bo,"))   # Pipeline first name wins
        self.assertEqual(api.calls, [])                                                    # no Pipeline write
        q = self.queue(s3)
        self.assertNotIn("bo@k.com", q["items"])
        self.assertIn("hal@z.com", q["items"])
        self.assertNotIn("bo@k.com", q["declined"])
        self.assertEqual(q["intermediaries"]["bo@k.com"]["invited_at"][:4], "2030")
        self.assertTrue(q["intermediaries"]["bo@k.com"]["invited"])
        self.assertIn("i@k.com", q["intermediaries"])

    def test_approval_email_unchanged_sender(self):
        ses = SES()
        self.assertTrue(lf._daq_send_approval_email(ses, "x@z.com", "X", "/deal/1"))
        kw = ses.sent[0]
        self.assertEqual(kw["Message"]["Subject"]["Data"], lf.DAQ_APPROVED_SUBJECT)
        self.assertEqual(kw["Source"], lf.MAILER_FROM)

    def test_greeting_fallback(self):
        ses = SES()
        post(self.s3({"fin@k.com": {"first_name": "Fiona"}}), "invite", "fin@k.com", Api(), ses=ses)
        self.assertTrue(ses.sent[0]["Message"]["Body"]["Text"]["Data"].startswith("Hi Fiona,\n\n"))
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        ses = SES()
        post(self.s3({"fin@k.com": {}}), "invite", "fin@k.com", Api(), ses=ses)
        self.assertEqual(ses.sent[0]["Message"]["Body"]["Text"]["Data"], self.sent_text("Hello,"))
        html = lf._render_access_queue_section(self.s3({"fin@k.com": {}}), now=NOW, jwt="jwt")
        self.assertIn('data-body="Hello,', html)

    def test_get_never_sends(self):
        ses = SES()
        ev = {"requestContext": {"http": {"method": "GET"}},
              "queryStringParameters": {"key": KEY, "view": "access-queue", "act": "invite", "email": "bo@k.com"},
              "body": "act=invite&email=bo%40k.com"}
        with mock.patch.object(lf, "_handle_access_queue_post", side_effect=AssertionError("GET must not post")), \
                mock.patch.object(lf, "_daq_ses_send", side_effect=AssertionError("GET must not send")):
            try:
                lf.handle_http_request(ev)
            except AssertionError:
                raise
            except Exception:
                pass                                       # page render may need AWS; it must just never send
        self.assertEqual(ses.sent, [])

    def test_refused_for_investor_row(self):
        s3, ses = self.s3({"hal@z.com": {"person_id": "302"}}), SES()
        r = post(s3, "invite", "hal@z.com", Api(), ses=ses)
        self.assertIn("only intermediaries in the queue can be invited", r["body"])
        self.assertEqual(ses.sent, [])
        self.assertIn("hal@z.com", self.queue(s3)["items"])

    def test_refused_when_not_in_queue(self):
        ses = SES()
        r = post(self.s3({}), "invite", "bo@k.com", Api(), ses=ses)
        self.assertIn("no longer in the queue", r["body"])
        self.assertEqual(ses.sent, [])

    def test_refused_within_30_days(self):
        recent = datetime.fromtimestamp(NOW - 29 * 86400, timezone.utc).isoformat(timespec="seconds")
        s3, ses = self.s3({"bo@k.com": {}}, {"intermediaries": {"bo@k.com": {"invited_at": recent}}}), SES()
        r = post(s3, "invite", "bo@k.com", Api(), ses=ses)
        self.assertIn(f"Already invited on {recent[:10]}.", r["body"])
        self.assertEqual(ses.sent, [])
        # a second press after a successful send is refused too
        s3, ses = self.s3({"bo@k.com": {}}), SES()
        post(s3, "invite", "bo@k.com", Api(), ses=ses)
        r = post(s3, "invite", "bo@k.com", Api(), ses=ses)
        self.assertIn("Already invited on", r["body"])
        self.assertEqual(len(ses.sent), 1)
        # older than 30 days: allowed again
        old = datetime.fromtimestamp(NOW - 31 * 86400, timezone.utc).isoformat(timespec="seconds")
        s3, ses = self.s3({"bo@k.com": {}}, {"intermediaries": {"bo@k.com": {"invited_at": old}}}), SES()
        self.assertIn("Invitation sent.", post(s3, "invite", "bo@k.com", Api(), ses=ses)["body"])

    def test_row_kept_when_send_fails(self):
        s3, ses = self.s3({"bo@k.com": {}}), SES(fail=True)
        logged = []
        with mock.patch("builtins.print", side_effect=lambda *a, **k: logged.append(" ".join(map(str, a)))):
            r = post(s3, "invite", "bo@k.com", Api(), ses=ses)
        self.assertIn("The invitation could not be sent.", r["body"])
        q = self.queue(s3)
        self.assertIn("bo@k.com", q["items"])
        self.assertNotIn("bo@k.com", q["intermediaries"])
        fails = [l for l in logged if "invitation" in l]
        self.assertEqual(len(fails), 1)
        self.assertNotIn("bo@k.com", fails[0])
        self.assertNotIn("Bo", fails[0])

    def test_intermediaries_preserved_by_every_queue_write(self):
        inter = {"i@k.com": {"email": "i@k.com", "reason": "intermediary"}}
        for act, email in (("approve", "hal@z.com"), ("decline", "hal@z.com"), ("remove", "bo@k.com"),
                           ("invite", "bo@k.com")):
            lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
            s3 = self.s3({"hal@z.com": {"person_id": "302"}, "bo@k.com": {}})
            post(s3, act, email, Api(), ses=SES())
            self.assertEqual(self.queue(s3)["intermediaries"]["i@k.com"], inter["i@k.com"], act)
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        s3 = self.s3({"reg@z.com": {}})
        lf._daq_drop_items(s3, ["reg@z.com"])
        self.assertIn("i@k.com", self.queue(s3)["intermediaries"])


# ── Domain auto-approval (act=auto_approve, posted by trades) ──────────────────
AUTO = {"email": "kim@acme.vc", "person_id": "302", "first_name": "Kim", "last_name": "Lee",
        "country": "Canada", "employer": "Acme", "accredited": "yes", "linkedin": "",
        "from": "/deal/77", "details_at": "2030-03-17T10:00:00+00:00", "domain": "acme.vc",
        "voucher_id": "900", "voucher_name": "Val Vouch", "voucher_level": "Substantive"}


def auto_post(s3, api, ses, **over):
    body = urlencode(dict(AUTO, act="auto_approve", **over))
    with mock.patch.object(lf, "call_pipeline_api", api), \
            mock.patch.object(lf.boto3, "client", side_effect=AssertionError("no real AWS client")):
        return lf._handle_access_queue_post({"body": body}, s3=s3, jwt="jwt", now=NOW, ses=ses)


class AutoApprove(unittest.TestCase):
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); self.log = p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def q(self, s3):
        return json.loads(s3.objects[(B, Q)])

    def test_success_same_path_as_approve_plus_note_and_email(self):
        s3, api, ses = store(QUEUE), Api(), SES()
        r = auto_post(s3, api, ses)
        self.assertEqual(json.loads(r["body"]), {"ok": True, "emailed": True, "saved": True})
        self.assertEqual(api.calls[0], ("PUT", "/people/302.json",
                                        {"person": {"custom_fields": {"custom_label_3923758": 7162165}}}))
        note = api.calls[1]
        self.assertEqual(note[:2], ("POST", "/notes.json"))
        self.assertEqual(note[2]["note"]["content"],
                         "Deal access auto-approved: email domain acme.vc matches Val Vouch (person id 900), "
                         "Investor Level Substantive.")
        self.assertEqual(note[2]["note"]["person_id"], 302)
        self.assertIn("302", json.loads(s3.objects[(B, A)]))
        q = self.q(s3)
        self.assertNotIn("kim@acme.vc", q["items"])                 # never the pending queue
        self.assertEqual(set(q["items"]), set(QUEUE["items"]))
        self.assertEqual(q["auto_approved"]["kim@acme.vc"]["voucher_id"], "900")
        self.assertEqual(len(ses.sent), 1)
        m = ses.sent[0]
        self.assertEqual(m["Destination"]["ToAddresses"], ["kim@acme.vc"])
        self.assertEqual(m["Message"]["Subject"]["Data"], lf.DAQ_APPROVED_SUBJECT)
        self.assertIn("Hi Kim,", m["Message"]["Body"]["Text"]["Data"])
        self.assertIn("https://trades.graciagroup.com/deal/77", m["Message"]["Body"]["Text"]["Data"])

    def test_pipeline_failure_writes_nothing_and_sends_nothing(self):
        s3, api, ses = store(QUEUE), Api(status=500), SES()
        r = auto_post(s3, api, ses)
        self.assertEqual(json.loads(r["body"]), {"ok": False, "reason": "pipeline"})
        self.assertEqual((s3.puts, ses.sent, len(api.calls)), ([], [], 1))

    def test_declined_address_refused_without_writes(self):
        s3, api, ses = store({"items": {}, "declined": {"kim@acme.vc": "2030-01-01T00:00:00+00:00"}}), Api(), SES()
        self.assertEqual(json.loads(auto_post(s3, api, ses)["body"])["reason"], "declined")
        self.assertEqual((api.calls, s3.puts, ses.sent), ([], [], []))

    def test_bad_requests_refused(self):
        for over in ({"person_id": ""}, {"voucher_id": "302"}, {"domain": "other.vc"}, {"voucher_id": "x"}):
            s3, api, ses = store(QUEUE), Api(), SES()
            self.assertEqual(auto_post(s3, api, ses, **over)["statusCode"], 400, over)
            self.assertEqual((api.calls, s3.puts), ([], []))

    def test_listed_7_days_below_queue_and_remove_only_drops_row(self):
        s3, api, ses = store(QUEUE), Api(), SES()
        auto_post(s3, api, ses)
        html = lf._render_access_queue_section(s3, now=NOW)
        self.assertLess(html.index("Deal access queue (3)"), html.index("Auto-approved (last 7 days) (1)"))
        auto = html[html.index("Auto-approved (last 7 days)"):]
        for s in ("Kim Lee", "kim@acme.vc", "Val Vouch", "https://app.pipelinecrm.com/people/900", "Domain acme.vc"):
            self.assertIn(s, auto)
        self.assertEqual(auto.count('method="post"'), 1)
        self.assertIn('name="act" value="remove"', auto)
        self.assertNotIn(">Approve<", auto)
        self.assertNotIn(">Decline<", auto)
        self.assertNotIn("Auto-approved", lf._render_access_queue_section(s3, now=NOW + 8 * 86400))
        api2 = Api()
        r = post(s3, "remove", "kim@acme.vc", api2)
        self.assertEqual(r["statusCode"], 303)
        self.assertEqual(api2.calls, [])
        self.assertNotIn("kim@acme.vc", self.q(s3).get("auto_approved", {}))
        self.assertEqual(set(self.q(s3)["items"]), set(QUEUE["items"]))

    def test_list_shows_even_with_empty_pending_queue(self):
        s3, api, ses = store({"items": {}, "declined": {}}), Api(), SES()
        auto_post(s3, api, ses)
        html = lf._render_access_queue_section(s3, now=NOW)
        self.assertIn("Deal access queue (0)", html)
        self.assertIn("Auto-approved (last 7 days) (1)", html)


class AccessEmailSignature(unittest.TestCase):
    """Approval + Partner Desk invite emails: Html and Text parts, full signature + RMS disclosure."""
    MARKS = ("Registered Representative, Rainmaker Securities", "WhatsApp: +1-917-549-8969",
             "DISCLOSURE: Rainmaker Securities, LLC")

    def setUp(self):
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)

    def check(self, kw, email):
        self.assertEqual(kw["Source"], lf.MAILER_FROM)
        self.assertEqual(kw["Destination"], {"ToAddresses": [email], "BccAddresses": list(lf.TO_ADDRS)})
        self.assertEqual(kw["ReplyToAddresses"], ["cgracia@rainmakersecurities.com"])
        body = kw["Message"]["Body"]
        self.assertEqual(set(body), {"Html", "Text"})
        h, t = body["Html"]["Data"], body["Text"]["Data"]
        for mark in self.MARKS:
            self.assertIn(mark, h)
            self.assertIn(mark, t)
        self.assertEqual(h.count("Chad Gracia"), 1)
        self.assertEqual(t.count("Chad Gracia"), 1)
        self.assertIn(lf.MAILER_SIGNATURE_HTML, h)
        self.assertIn("Aptos, Calibri, Arial, sans-serif", h)
        self.assertNotIn("<", t)
        return h, t

    def test_approval_email(self):
        ses = SES()
        self.assertTrue(lf._daq_send_approval_email(ses, "sophie@z.com", "Sophie", "/deal/55716152"))
        self.assertEqual(len(ses.sent), 1)
        h, t = self.check(ses.sent[0], "sophie@z.com")
        link = "https://trades.graciagroup.com/deal/55716152"
        self.assertIn(f"View the deal: {link}\n", t)
        self.assertIn(f'View the deal: <a href="{link}"', h)
        self.assertTrue(t.startswith("Hi Sophie,\n\n"))
        self.assertIn("<p", h)
        self.assertEqual(ses.sent[0]["Message"]["Subject"]["Data"], lf.DAQ_APPROVED_SUBJECT)

    def test_invite_email(self):
        ses = SES()
        subject, text = lf._daq_invite_text("Bo")
        lf._daq_ses_send(ses, "bo@k.com", subject, text)
        self.assertEqual(len(ses.sent), 1)
        h, t = self.check(ses.sent[0], "bo@k.com")
        self.assertIn(f'<a href="{lf.DAQ_PARTNER_DESK_URL}"', h)
        self.assertIn(lf.DAQ_PARTNER_DESK_URL, t)

    def test_disclosure_text_matches_html(self):
        d = lf.MAILER_DISCLOSURE_TEXT
        self.assertTrue(d.startswith("DISCLOSURE: Rainmaker Securities, LLC (\u201cRMS\u201d) is a FINRA registered"))
        self.assertIn("\n\nRISK FACTORS\n\n", d)
        self.assertNotIn("<", d)
        self.assertNotIn("&", d)
        self.assertEqual(d.count("\n\n") + 1, lf.MAILER_DISCLOSURE_HTML.count("<p "))
        self.assertTrue(lf.DAQ_SIGNATURE_TEXT.endswith(d + "\n"))

    def test_html_escapes_body(self):
        h, t = lf._daq_email_parts("Hi <b>&,\nline two\n\nChad Gracia\n")
        self.assertIn("<p style=\"margin:0 0 12px 0;\">Hi &lt;b&gt;&amp;,<br>line two</p>", h)
        self.assertTrue(t.startswith("Hi <b>&,\nline two\n\nChad Gracia\nRegistered"))


class Pipe:
    """Fake Pipeline: GET returns the person with `newsletter`; PUT/POST recorded."""
    def __init__(self, newsletter=None, put_status=200):
        self.calls, self.newsletter, self.put_status = [], newsletter, put_status

    def __call__(self, method, endpoint, payload=None, jwt=None, timeout=15):
        self.calls.append((method, endpoint, payload))
        if method == "GET":
            cf = {} if self.newsletter is None else {"custom_label_3775335": self.newsletter}
            return {"status": 200, "data": {"id": 302, "custom_fields": cf}}
        return {"status": self.put_status, "data": {}}


class AskForMoreInfo(unittest.TestCase):
    """Bell on investor rows: one email, Weekly Newsletter -> Confirm when blank, row parked."""
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        lf._daq_live_tried.clear()
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def q(self, s3):
        return json.loads(s3.objects[(B, Q)])

    def test_send_sets_confirm_and_parks(self):
        s3, ses, api = store(QUEUE), SES(), Pipe()
        r = post(s3, "ask", "hal@z.com", api, ses=ses)
        self.assertEqual(r["statusCode"], 303)
        self.assertEqual(len(ses.sent), 1)
        msg = ses.sent[0]
        self.assertEqual(msg["Destination"]["ToAddresses"], ["hal@z.com"])
        self.assertEqual(msg["Subject"]["Data"] if "Subject" in msg else msg["Message"]["Subject"]["Data"],
                         lf.DAQ_ASK_SUBJECT)
        text = msg["Message"]["Body"]["Text"]["Data"]
        for s in ("Hi Hal,", "LinkedIn", "accredited investor", lf.IQF_URL_NATURAL, lf.IQF_URL_ENTITY):
            self.assertIn(s, text)
        self.assertIn(("PUT", "/people/302.json",
                       {"person": {"custom_fields": {"custom_label_3775335": 6613673}}}), api.calls)
        self.assertFalse(any(c[0] == "PUT" and "custom_label_3923758" in json.dumps(c[2]) for c in api.calls))
        it = self.q(s3)["items"]["hal@z.com"]
        self.assertTrue(it["asked_at"].startswith("2030"))
        self.assertEqual(it["asked_newsletter"], "set to Confirm")
        self.assertNotIn("hal@z.com", self.q(s3)["declined"])
        html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        self.assertIn("Deal access queue (2)", html)
        self.assertIn("Awaiting access: asked for LinkedIn or IQF (1)", html)

    def test_existing_newsletter_left_alone(self):
        for val in (6613674, 6546189, 6582981):
            s3, api = store(QUEUE), Pipe(newsletter=val)
            post(s3, "ask", "hal@z.com", api, ses=SES())
            self.assertFalse(any(c[0] == "PUT" for c in api.calls), val)
            self.assertEqual(self.q(s3)["items"]["hal@z.com"]["asked_newsletter"], "left as is")

    def test_no_crm_record_still_sends(self):
        s3, ses, api = store(QUEUE), SES(), Pipe()
        r = post(s3, "ask", "new@z.com", api, ses=ses)
        self.assertEqual(len(ses.sent), 1)
        self.assertEqual(api.calls, [])
        self.assertIn("no CRM record", r["body"])
        self.assertTrue(self.q(s3)["items"]["new@z.com"]["asked_at"])

    def test_email_failure_changes_nothing(self):
        s3, api = store(QUEUE), Pipe()
        r = post(s3, "ask", "hal@z.com", api, ses=SES(fail=True))
        self.assertIn(lf.DAQ_ASK_FAILED_MSG, r["body"])
        self.assertEqual(api.calls, [])
        self.assertNotIn("asked_at", self.q(s3)["items"]["hal@z.com"])

    def test_second_ask_refused(self):
        s3 = store(QUEUE)
        post(s3, "ask", "hal@z.com", Pipe(), ses=SES())
        ses = SES()
        r = post(s3, "ask", "hal@z.com", Pipe(), ses=ses)
        self.assertIn("Already asked", r["body"])
        self.assertEqual(ses.sent, [])

    def test_comes_back_when_they_ask_again(self):
        it = dict(QUEUE["items"]["hal@z.com"], asked_at="2030-03-18T00:00:00+00:00")
        self.assertTrue(lf._daq_asked_state(it))
        self.assertFalse(lf._daq_asked_state(dict(it, last_at="2030-03-19T00:00:00+00:00")))
        self.assertFalse(lf._daq_asked_state(dict(it, details_at="2030-03-19T00:00:00+00:00")))
        self.assertFalse(lf._daq_asked_state(QUEUE["items"]["hal@z.com"]))

    def test_preview_matches_sent_text(self):
        from html import unescape
        s3 = store(QUEUE)
        html = lf._render_access_queue_section(s3, now=NOW, jwt="jwt")
        row = html.split("hal@z.com", 1)[1].split("</tr>", 1)[0]
        bell = row.split('data-act="ask"', 1)[1]
        body = unescape(bell.split('data-body="', 1)[1].split('"', 1)[0])
        ses = SES()
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        post(s3, "ask", "hal@z.com", Pipe(), ses=ses)
        self.assertEqual(lf._daq_strip_signoff(body) + "\n\n" + lf.DAQ_SIGNATURE_TEXT,
                         ses.sent[0]["Message"]["Body"]["Text"]["Data"])


class SameTabForms(unittest.TestCase):
    """The brief has <base target="_blank">: queue forms must stay in the same tab and the
    pop-up's Send must post in the background (no new brief windows)."""
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def test_every_queue_form_targets_self(self):
        html = lf._render_access_queue_section(store(QUEUE), now=NOW, jwt="jwt")
        self.assertGreater(html.count('<form method="post"'), 0)
        self.assertEqual(html.count('<form method="post"'), html.count('target="_self"'))

    def test_modal_send_uses_fetch(self):
        html = lf._render_access_queue_section(store(QUEUE), now=NOW, jwt="jwt")
        self.assertIn("fetch(f.action", html)
        self.assertIn("redirect:'manual'", html)
        self.assertIn('id="daq-invite-status"', html)
        for bad in ("alert(", "confirm(", "prompt("):
            self.assertNotIn(bad, html)


class RemindBell(unittest.TestCase):
    """Bell on rows already asked for more information."""
    def setUp(self):
        lf._daq_slim_cache.update({"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None})
        p = mock.patch("builtins.print"); p.start(); self.addCleanup(p.stop)
        p = mock.patch.dict(os.environ, {"BRIEF_PAGE_KEY": KEY}); p.start(); self.addCleanup(p.stop)

    def asked(self, hours):
        at = datetime.fromtimestamp(NOW - hours * 3600, timezone.utc).isoformat()
        it = dict(QUEUE["items"]["hal@z.com"], first_at="2029-01-01T00:00:00+00:00",
                  last_at="2029-01-01T00:00:00+00:00", asked_at=at)
        return store({"items": {"hal@z.com": it}, "declined": {}})

    def test_bell_and_popup_shown_when_only_asked_rows(self):
        html = lf._render_access_queue_section(self.asked(48), now=NOW, jwt="jwt")
        self.assertIn("Deal access queue (0)", html)
        self.assertEqual(html.count('class="daq-bell"'), 1)
        self.assertIn('data-keep="1"', html)
        self.assertIn('id="daq-invite-modal"', html)

    def test_reminder_sends_and_counts(self):
        s3, ses = self.asked(48), SES()
        post(s3, "ask", "hal@z.com", Api(), ses=ses)
        self.assertEqual(len(ses.sent), 1)
        text = ses.sent[0]["Message"]["Body"]["Text"]["Data"]
        self.assertIn("Following up", text)
        self.assertIn(lf.IQF_URL_NATURAL, text)
        it = json.loads(s3.objects[(B, Q)])["items"]["hal@z.com"]
        self.assertEqual(it["asked_count"], 2)
        self.assertTrue(lf._daq_asked_state(it))
        ses2 = SES()
        self.assertIn("Already asked", post(s3, "ask", "hal@z.com", Api(), ses=ses2)["body"])
        self.assertEqual(ses2.sent, [])
