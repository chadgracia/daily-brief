import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import lf  # noqa: E402

BOUNCING = 3940558
WON = 111802
LOST = 111801
WL = lf.TAG_WHITELIST_CONTACT_ESTABLISHED


def person(pid, name, company_id=None, tags=(), **cf):
    fields = {lf.CF_EMAIL_STATUS: BOUNCING}
    fields.update(cf)
    return {"id": pid, "full_name": name, "email": "x@dead.example",
            "company_id": company_id,
            "predefined_contacts_tag_ids": list(tags), "custom_fields": fields}


def deal(did, stage, pids, size=None, company="Acme", updated="2024/05/01 10:00:00 +0000"):
    cf = {lf.CF_TICKET_MAX: size} if size else {}
    return {"id": did, "deal_stage": {"id": stage}, "company": {"name": company},
            "people": [{"id": p} for p in pids], "updated_at": updated,
            "custom_fields": cf}


class LeadsRankTests(unittest.TestCase):
    def build(self, people, deals=(), closed=()):
        rows = lf._build_leads_to_revive(people, [{"id": 9, "name": "Firm"}], set(),
                                         deals=list(deals), closed_deals=list(closed))
        return {r["person_id"]: r for r in rows}, rows

    def test_tiers(self):
        people = [
            person(1, "Trader", tags=[WL]),
            person(2, "Engaged"),
            person(3, "Vetted", tags=[WL]),
            person(4, "Cold"),
            person(5, "Forms", **{lf.CF_IQF: lf.OPT_IQF_YES}),
            person(6, "LowPri", tags=[WL], **{lf.CF_SEC_PRIORITY: lf.OPT_SEC_PRIORITY_LOW}),
        ]
        by, _ = self.build(people, deals=[deal(11, lf.STAGE_INQUIRY, [2])],
                           closed=[deal(10, WON, [1], size=1200000)])
        self.assertEqual([by[i]["tier"] for i in (1, 2, 3, 4, 5, 6)],
                         ["A", "B", "C", "D", "B", "D"])
        self.assertEqual(by[1]["why"], "1 won · $1.2M · 2024 · Acme")
        self.assertIn("none closed", by[2]["why"])
        self.assertEqual(by[4]["action"], "")

    def test_lost_deal_is_engaged_not_traded(self):
        by, _ = self.build([person(1, "Lost")], closed=[deal(10, LOST, [1], size=5e6)])
        self.assertEqual(by[1]["tier"], "B")

    def test_firm_staff_replace_at_firm(self):
        people = [
            person(1, "Partner", company_id=9, **{lf.CF_TRANSACTOR_TYPE: 6484808}),
            person(2, "Staffer", company_id=9),
            person(3, "FamilyOffice", company_id=9, **{lf.CF_TRANSACTOR_TYPE: 6484811}),
        ]
        by, _ = self.build(people, closed=[deal(10, WON, [1], size=2e6)])
        self.assertEqual(by[1]["tier"], "A")
        self.assertEqual(by[1]["action"], lf.LEAD_ACTION_REPLACE)
        self.assertEqual(by[2]["tier"], "C")
        self.assertEqual(by[2]["action"], lf.LEAD_ACTION_REPLACE)
        self.assertIn("Firm traded", by[2]["why"])
        self.assertEqual(by[3]["action"], lf.LEAD_ACTION_FOLLOW)

    def test_order_and_duplicates(self):
        people = [person(1, "Small"), person(2, "Big"), person(3, "Cold")]
        d_big = deal(10, WON, [2], size=5e6)
        _, rows = self.build(people, deals=[d_big],
                             closed=[d_big, deal(12, WON, [1], size=1e5)])
        self.assertEqual([r["person_id"] for r in rows], [2, 1, 3])
        self.assertEqual(rows[0]["why"].split(" · ")[0], "1 won")

    def test_no_history_still_ranks(self):
        rows = lf._build_leads_to_revive([person(1, "X", tags=[WL])], [], set())
        self.assertEqual(rows[0]["tier"], "C")

    def test_closed_archive_unreadable(self):
        class Boom:
            def get_object(self, **k):
                raise RuntimeError("AccessDenied")
        self.assertIsNone(lf._load_closed_deals(Boom()))


if __name__ == "__main__":
    unittest.main()
