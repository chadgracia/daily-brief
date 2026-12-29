"""Live bids in the weekly mailer (Dec 29 2026)."""
import os
import sys
import unittest
from datetime import date
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from test_partner_desk import lf  # noqa: E402

TODAY = date(2026, 12, 29)


def bid(did, name="Kraken", price=19, size=1000000, conf="2026/12/28", created="2026/12/28 10:00:00 +0000"):
    return {"id": did, "name": name + ": Buy", "company": {"name": name}, "created_at": created,
            "updated_at": "2026/12/29 10:00:00 +0000", "deal_stage": {"id": lf.STAGE_FIRM},
            "primary_contact": {"first_name": "Robin", "last_name": "Secretbuyer"},
            "custom_fields": {lf.CF_DEAL_SIDE: lf.OPT_BUY, lf.CF_GROSS: price, lf.CF_TICKET_MIN: size,
                              lf.CF_TICKET_MAX: size, lf.CF_LAST_CONFIRMED: conf,
                              lf.CF_STRUCTURE: lf.OPT_STRUCT_DIRECT}}


class Fresh(unittest.TestCase):
    def ids(self, *deals):
        return [d["id"] for d in lf._mailer_live_bids(list(deals), TODAY)]

    def test_stale_and_empty_left_out(self):
        old = "2026/08/10 10:00:00 +0000"
        self.assertEqual(self.ids(bid(1), bid(2, conf="2026/08/10", created=old),
                                  bid(3, conf="2026/12/01", created=old), bid(4, conf=None),
                                  bid(5, price=None, size=None), bid(6, conf=None, created=None)), [1, 3, 4])

    def test_priced_bids_first_then_high_to_low(self):
        self.assertEqual(self.ids(bid(1, "Zipline", 105), bid(2, "Anduril", None), bid(3, "Zipline", 115)), [3, 1, 2])


class Email(unittest.TestCase):
    def test_bid_row_without_buyer_identity(self):
        html = lf._render_mailer_email("Al", 42, [], [("Kraken", 9), ("Stripe", 7)], {}, True, "", [bid(1)])
        for want in ("Live bids", "$19.00", "$1M", "co=Kraken", "7 Buyers"):
            self.assertIn(want, html)
        for never in ("Secretbuyer", "Robin", "did=1&", "9 Buyers"):
            self.assertNotIn(never, html)
        self.assertEqual(html.count("Kraken</span>"), 1)

    def test_no_price_and_no_bids(self):
        self.assertIn("Open to offers", lf._render_mailer_email("Al", 42, [], [], {}, True, "", [bid(1, price=None)]))
        base = lf._render_mailer_email("Al", 42, [], [("Kraken", 9)], {}, True, "")
        self.assertNotIn("Live bids", base)
        self.assertIn("9 Buyers", base)

    def test_composer_shows_buyer_only_to_chad(self):
        html = lf._mailer_bid_column([bid(1)], {"1"})
        self.assertIn("Secretbuyer", html)
        self.assertIn('value="1" checked', html)


if __name__ == "__main__":
    unittest.main()
