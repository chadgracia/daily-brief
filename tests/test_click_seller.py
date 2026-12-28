import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import FakeS3, FakeSES, lf  # noqa: E402

BUY, SELL, HOLD = lf.CF_PERSON_BUY_INTERESTS, lf.CF_PERSON_SELL_INTERESTS, lf.CF_PERSON_HOLD_INTERESTS
AGENT = {"security_ids": {"SpaceX": {"h": 1, "b": 101, "s": 2}, "Zipline": {"h": 3, "b": 103, "s": 4}}}
S, B = 5011675, 5077819


def deal(did, co, side, pid, email="x@other.com", stage=2109142):
    return {"id": did, "name": co, "company": {"id": 9, "name": co}, "deal_stage": {"id": stage},
            "primary_contact_id": pid, "primary_contact": {"id": pid, "email": email},
            "custom_fields": {"custom_label_1958": side}}


OFFER = deal(7, "SpaceX", S, 99)


class Clicks(unittest.TestCase):
    def go(self, cf=None, live=(), closed=(), kind="deal", email="a@fund.com"):
        objs = {("pipeline-token", "agent-data.json"): json.dumps(AGENT).encode(),
                ("full-pipeline-cache", "deals.json"): json.dumps({"deals": [OFFER, *live]}).encode(),
                ("full-pipeline-cache", lf.CLOSED_DEALS_KEY): json.dumps({"deals": list(closed)}).encode()}
        s3, ses, puts = FakeS3(objs), FakeSES(), []
        person = {"id": 42, "first_name": "A", "last_name": "B", "email": email, "custom_fields": cf or {}}

        def api(method, endpoint, payload=None, jwt=None, timeout=15):
            if method == "PUT":
                puts.append(payload["person"]["custom_fields"][BUY])
            return {"status": 200, "data": person if endpoint == "/people/42.json" else {}}

        patches = [mock.patch.object(lf.boto3, "client", side_effect=lambda svc, **k: ses if svc == "ses" else s3),
                   mock.patch.object(lf, "call_pipeline_api", side_effect=api),
                   mock.patch.object(lf, "get_jwt", return_value="j"),
                   mock.patch.object(lf, "_classify_click", return_value="human")]
        for p in patches:
            p.start()
        try:
            if kind == "deal":
                lf._handle_mailer_click({"pid": "42", "did": "7", "t": lf._mailer_token("42", "7")}, "POST", {})
            else:
                q = {"pid": "42", "co": "SpaceX", "t": lf._mailer_token("42", "c:SpaceX")}
                if kind == "info":
                    q["m"] = "1"
                lf._handle_mailer_click_co(q, "POST", {})
        finally:
            mock.patch.stopall()
        self.assertEqual(len(ses.sent), 1)
        m = ses.sent[0]["Message"]
        return puts, m["Subject"]["Data"], m["Body"]["Text"]["Data"]

    def blocked(self, why, **kw):
        for kind in ("deal", "info"):
            puts, subj, body = self.go(kind=kind, **kw)
            self.assertEqual(puts, [], kind)
            self.assertTrue(subj.startswith("[Seller] "), subj)
            self.assertIn(why, body)

    def counted(self, **kw):
        for kind in ("deal", "info"):
            puts, subj, body = self.go(kind=kind, **kw)
            self.assertEqual(len(puts), 1, kind)
            self.assertIn(101, puts[0])
            self.assertNotIn("[Seller]", subj)

    def test_plain_buyer_counts(self):
        self.counted()
        self.counted(cf={BUY: [103]})

    def test_sell_interest_same_company(self):
        self.blocked("has a Sell Interest in SpaceX", cf={SELL: [2], BUY: [103]})

    def test_sell_interest_elsewhere_still_counts(self):
        self.counted(cf={SELL: [4]})

    def test_own_sell_deal_live_or_closed(self):
        mine = deal(8, "SpaceX", S, 42)
        self.blocked("their own Sell deal", live=[mine], cf={BUY: [103]})
        self.blocked("their own Sell deal", closed=[deal(8, "SpaceX", S, 42, stage=2348038)], cf={BUY: [103]})

    def test_colleague_live_only(self):
        self.blocked("their firm has a live Sell deal", live=[deal(8, "SpaceX", S, 50, "c@fund.com")], cf={BUY: [103]})
        self.counted(closed=[deal(8, "SpaceX", S, 50, "c@fund.com")], cf={BUY: [103]})
        self.counted(live=[deal(8, "SpaceX", S, 50, "c@gmail.com")], email="a@gmail.com", cf={BUY: [103]})

    def test_seller_only_elsewhere(self):
        self.blocked("IQF Unnecessary", cf={lf.CF_IQF: lf.OPT_IQF_UNNECESSARY})
        self.blocked("no buying history", live=[deal(8, "Zipline", S, 42)])

    def test_sells_one_buys_others_counts(self):
        self.counted(live=[deal(8, "Zipline", S, 42)], cf={BUY: [103]})
        self.counted(live=[deal(8, "Zipline", S, 42), deal(9, "Zipline", B, 42)])

    def test_buy_deal_in_company_wins(self):
        self.counted(live=[deal(8, "SpaceX", S, 42)], closed=[deal(9, "SpaceX", B, 42)], cf={SELL: [2]})

    def test_holder_counts(self):
        self.counted(cf={HOLD: [1]})

    def test_make_an_offer_never_buy_interest(self):
        puts, subj, body = self.go(kind="offer")
        self.assertEqual(puts, [])
        self.assertIn("(make an offer)", subj)
        self.assertIn("sellers' button", body)

    def test_existing_interest_untouched(self):
        puts, subj, body = self.go(cf={BUY: [101]})
        self.assertEqual(puts, [])
        self.assertIn("already on file", body)

    def test_unreadable_deals_not_recorded(self):
        with mock.patch.object(lf, "_fetch_json", side_effect=RuntimeError("down")):
            self.assertEqual(lf._click_seller_reason(FakeS3({}), {"id": 42}, "SpaceX"),
                             "could not check whether they are a seller")


if __name__ == "__main__":
    unittest.main()
