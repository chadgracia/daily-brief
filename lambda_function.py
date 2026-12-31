import base64
import concurrent.futures
import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
import uuid
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from html import escape, unescape
from urllib.parse import quote

import boto3

S3_BUCKET = "full-pipeline-cache"
S3_REGION = "us-east-1"
SES_REGION = "us-east-1"

FROM_ADDR = "agent@agent.graciagroup.com"
TO_ADDRS = ["cgracia@rainmakersecurities.com"]
WRITE_CLICK_NOTES = False  # Pipeline notes for mailer clicks disabled Oct 2026 — clicks are still logged to S3 and human clicks still email Chad

PIPELINE_DEAL_URL = "https://app.pipelinecrm.com/deals/{}"
PIPELINE_PERSON_URL = "https://app.pipelinecrm.com/people/{}"
TRADES_DEAL_URL = "trades.graciagroup.com/deals/{}"
NUDGE_URL = "https://ak5zolfpynhrimrsuw5rbjchwu0ktexz.lambda-url.us-east-1.on.aws/"
NUDGE_KEY = os.environ.get("NUDGE_KEY", "")

MASTER_CSS_URL = "https://s3.us-east-1.amazonaws.com/main.css/master.css"

IQF_URL_ENTITY = (
    "https://www.rainmakersecurities.com/"
    "investor-qualification-form-for-entity-persons"
)
IQF_URL_NATURAL = (
    "https://www.rainmakersecurities.com/"
    "investor-qualification-form-for-natural-persons"
)
CEF_URL_ENTITY = (
    "https://www.rainmakersecurities.com/"
    "client-engagement-form-for-entity-persons"
)
CEF_URL_NATURAL = (
    "https://www.rainmakersecurities.com/"
    "client-engagement-form-for-natural-persons"
)

CF_DEAL_SIDE = "custom_label_1958"
CF_GROSS = "custom_label_3064339"
CF_NET = "custom_label_3064369"
CF_STRUCTURE = "custom_label_3064360"
CF_NEXUS = "custom_label_3751449"
CF_TICKET_MIN = "custom_label_3065488"
CF_TICKET_MAX = "custom_label_3064645"
CF_MKT_ASK = "custom_label_3997297"
CF_MKT_BID = "custom_label_3997298"
CF_IQF = "custom_label_3763008"
CF_CEF = "custom_label_3796440"
CF_NEWSLETTER = "custom_label_3775335"
CF_EMAIL_STATUS = "custom_label_2447206"
CF_PERSON_BUY_INTERESTS = "custom_label_3322093"
CO_NAME_ALIASES = {
    "science corp": "Science",
    "science corp.": "Science",
    "science corporation": "Science",
}


# Company links that open the company's own site instead of a deal page (Chad, Dec 29 2026).
# A fixed list, so a mailer link can never be pointed at another address.
CO_WEBSITES = {"uforce": "https://www.uforce.com/"}


def _co_lookup_name(name):
    n = str(name or "").strip()
    return CO_NAME_ALIASES.get(n.lower(), n)


# RMS General Counsel: firm-level no-solicitation list (normalized: lowercase, no spaces).
NO_SOLICIT_COMPANIES = {"openevidence"}


_restricted_names_cache = {"at": 0.0, "names": frozenset()}


def _norm_company(name):
    return str(name or "").strip().lower().replace(" ", "")


def _restricted_names():
    """Normalized names in restricted-issuers.json, cached 10 min; unreadable keeps the last."""
    c = _restricted_names_cache
    if time.time() - c["at"] > 600:
        c["at"] = time.time()
        try:
            obj = boto3.client("s3", region_name=S3_REGION).get_object(Bucket=S3_BUCKET, Key="restricted-issuers.json")
            rows = json.loads(obj["Body"].read()).get("companies") or []
            c["names"] = frozenset(_norm_company(r.get("name")) for r in rows if r.get("name"))
        except Exception as e:
            print(f"restricted: list not read ({type(e).__name__})")
    return c["names"]


def _is_no_solicit(name):
    """Never marketed: the General Counsel list above, or RMS Restricted in Pipeline."""
    n = _norm_company(name)
    return bool(n) and (n in NO_SOLICIT_COMPANIES or n in _restricted_names())


def _restricted_send_gate(s3):
    """Called before a bulk send: re-read the RMS Restricted flags so one set today counts.
    Returns an error text when the list can't be trusted (the send is then refused), else ''."""
    res = refresh_restricted(s3=s3, mark=False)
    _restricted_names_cache["at"] = 0.0
    if res.get("ok"):
        return ""
    try:
        built = _daq_ts(_daq_read(s3, RESTRICTED_KEY).get("built_at"))
        if built is not None and time.time() - built < 3 * 86400:
            return ""
    except Exception:
        pass
    return "Nothing sent: the restricted-company list could not be checked. Please try again in a few minutes."

CF_PERSON_SELL_INTERESTS = "custom_label_3759156"
CF_PERSON_HOLD_INTERESTS = "custom_label_3740611"
CF_COMPANY_HIGH_PRIORITY = "custom_label_4002734"
HP_SPV_SELLER = 7190470     # High Priority: "Source SPV Seller"
HP_DIRECT_SELLER = 7190471  # High Priority: "Source Direct Seller"
CF_AGENT_AGREEMENT = "custom_label_3714334"
CF_TOP_SPV_MANAGER = "custom_label_3948282"
CF_SEC_PRIORITY = "custom_label_3912746"
CF_INVESTOR_LEVEL = "custom_label_3923758"
CF_TRANSACTOR_TYPE = "custom_label_3759163"
CF_TICKET_SIZE = "custom_label_3052210"
CF_NOTICE = "custom_label_3815544"
CF_MAX_SIZE = "custom_label_3064645"
CF_SHARE_COUNT = "custom_label_3070843"

OPT_SELL = 5011675
OPT_BUY = 5077819
OPT_STRUCT_DIRECT = 6250090
OPT_STRUCT_FUND = 5077906
OPT_NEXUS_DIRECT = 6460632
OPT_IQF_YES = 6496840
OPT_IQF_PENDING = 6496842
OPT_IQF_NO = 6496841
OPT_CEF_YES = 6600515
OPT_CEF_PENDING = 6600514
OPT_CEF_NO = 6600513
OPT_CEF_NA = 6600516
OPT_AGENT_YES_BUYSIDE = 6354274
OPT_AGENT_YES_SELLSIDE = 6354277

AGENT_YES_OPTS = {OPT_AGENT_YES_BUYSIDE, OPT_AGENT_YES_SELLSIDE}

OPT_SPV_BUILD_CONNECTION = 7026574   # Whitelisted: Build Connection
OPT_SPV_MONTHLY_UPDATES = 7026575    # Whitelisted: Monthly Updates
OPT_SPV_SCREEN = 7026573             # Screen
OPT_SPV_SCREENING = 7026576          # Screening
SPV_WHITELISTED_OPTS = {OPT_SPV_BUILD_CONNECTION, OPT_SPV_MONTHLY_UPDATES}
SPV_SCREEN_OPTS = {OPT_SPV_SCREEN, OPT_SPV_SCREENING}
SPV_OPT_LABELS = {
    OPT_SPV_BUILD_CONNECTION: "Whitelisted: Build Connection",
    OPT_SPV_MONTHLY_UPDATES: "Whitelisted: Monthly Updates",
    OPT_SPV_SCREEN: "Screen",
    OPT_SPV_SCREENING: "Screening",
}

OPT_SEC_PRIORITY_HIGH = 6919452      # High - Decision-Maker with Cash

OPT_NEWSLETTER_SUBSCRIBED_WEEKLY = 6613674

OPT_NOTICE_POST = 6762534
OPT_NOTICE_UPDATE = 6762537
NOTICE_ACTIONABLE = {OPT_NOTICE_POST, OPT_NOTICE_UPDATE}

POST_STRUCTURE_LABELS = {
    6250090: "Direct",
    5077906: "Fund/SPV",
    5077903: "Forward",
    6361933: "Unknown",
    5077909: "None",
}

NEWSLETTER_OPTS = {OPT_NEWSLETTER_SUBSCRIBED_WEEKLY, 6613673, 6582981}

EMAIL_STATUS_REASONS = {
    3940558: "Bouncing",
    3940678: "Needed",
}

TAG_WHITELIST_CONTACT_ESTABLISHED = 3280123
REASON_NO_WORK_EMAIL = "No work email"

STRUCTURE_LABELS = {
    OPT_STRUCT_DIRECT: "Direct",
    OPT_STRUCT_FUND: "Fund",
}

OPT_IQF_UNNECESSARY = 6596073

IQF_LABELS = {
    OPT_IQF_YES: "✓",
    OPT_IQF_PENDING: "…",
    OPT_IQF_NO: "✗",
    OPT_IQF_UNNECESSARY: "✓",
}

CEF_LABELS = {
    OPT_CEF_YES: "✓",
    OPT_CEF_PENDING: "…",
    OPT_CEF_NO: "✗",
    OPT_CEF_NA: "✗",
}

STAGE_FIRM = 111800
STAGE_MATCHED = 2381534
STAGE_INQUIRY = 2109142
STAGE_HOLD = 2094373
STAGE_CONFIRM = 2388323
STAGE_LOI_SIGNED = 2517909
STAGE_TRANSFER_NOTICE = 2533998
STAGE_SPA_SIGNED = 2381535

ACTIVE_STAGES = {STAGE_FIRM, STAGE_MATCHED, STAGE_INQUIRY, STAGE_HOLD, STAGE_CONFIRM}
MARKET_STAGES = ACTIVE_STAGES - {STAGE_HOLD}

STAGE_LABELS = {
    STAGE_FIRM: "FIRM",
    STAGE_MATCHED: "MATCHED",
    STAGE_INQUIRY: "INQUIRY",
    STAGE_HOLD: "HOLD",
    STAGE_CONFIRM: "CONFIRM",
    STAGE_LOI_SIGNED: "LOI SIGNED",
    STAGE_TRANSFER_NOTICE: "TRANSFER NOTICE",
    STAGE_SPA_SIGNED: "SPA SIGNED",
}

TIGHT_PCT = 0.10
TICKET_TOLERANCE = 0.10
BIG_BID_MIN = 1000000

TO_CLOSE_ALL_STAGES = {STAGE_MATCHED, STAGE_LOI_SIGNED, STAGE_TRANSFER_NOTICE}
TO_CLOSE_AGED_STAGE = None
TO_CLOSE_AGE_DAYS = 30

NEG_DISTANCE_BG = "#d4edda"

FONT_STACK = (
    "-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,"
    "Helvetica,Arial,sans-serif"
)
BODY_STYLE = (
    f"font-family:{FONT_STACK}; margin:0; padding:0; background:#ffffff;"
    " color:#1f2937; font-size:14px; line-height:1.5;"
)
CONTAINER_STYLE = "max-width:960px; margin:0 auto; padding:24px;"
H1_STYLE = (
    f"font-family:{FONT_STACK}; font-size:40px; font-weight:700;"
    " color:#0f172a; letter-spacing:-0.02em; line-height:1.1;"
    " margin:0 0 24px 0;"
)
H2_STYLE = (
    f"font-family:{FONT_STACK}; font-size:20px; font-weight:600;"
    " color:#111827; letter-spacing:-0.01em;"
    " border-bottom:1px solid #e5e7eb; padding-bottom:6px;"
    " margin:32px 0 12px 0;"
)
SUB_SUMMARY_STYLE = (
    "font-size:13px; color:#4b5563; margin:0 0 4px 0; font-weight:normal;"
)
TABLE_STYLE = "width:100%; border-collapse:collapse; table-layout:fixed;"
TH_BASE = (
    "background:#f9fafb; font-weight:600; font-size:12px;"
    " color:#6b7280;"
    " padding:8px 10px; text-align:left;"
    " border-bottom:1px solid #f3f4f6;"
    " word-wrap:break-word; overflow-wrap:break-word;"
)
TD_STYLE = (
    "font-size:13px; color:#1f2937; padding:10px;"
    " border-bottom:1px solid #f3f4f6;"
    " word-wrap:break-word; overflow-wrap:break-word;"
    " vertical-align:top;"
)
LINK_STYLE = "color:#2563eb; text-decoration:none;"
LINK_STYLE_500 = "color:#2563eb; text-decoration:none; font-weight:500;"
SECTION_GAP_HTML = '<div style="height: 24px;"></div>'
SUB_HEADING_STYLE = (
    "font-size:14px; font-weight:600; color:#4b5563;"
    " margin:16px 0 6px 0;"
)


def _normalize_id(v):
    if v is None:
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return v


def _cf(record, key):
    cf = record.get("custom_fields") or {}
    return cf.get(key)


def _cf_option_id(record, key):
    v = _cf(record, key)
    if v is None:
        return None
    if isinstance(v, dict):
        v = v.get("option_id") or v.get("id") or v.get("value")
    elif isinstance(v, list) and v:
        first = v[0]
        if isinstance(first, dict):
            v = first.get("option_id") or first.get("id")
        else:
            v = first
    if v is None:
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _cf_option_ids(record, key):
    v = _cf(record, key)
    if v is None:
        return set()
    items = v if isinstance(v, list) else [v]
    out = set()
    for item in items:
        if isinstance(item, dict):
            raw = (
                item.get("option_id")
                or item.get("id")
                or item.get("company_id")
                or item.get("value")
            )
        else:
            raw = item
        if raw is None:
            continue
        try:
            out.add(int(raw))
        except (TypeError, ValueError):
            continue
    return out


def _cf_number(record, key):
    v = _cf(record, key)
    if isinstance(v, dict):
        v = v.get("value") or v.get("amount") or v.get("number")
    if v in (None, ""):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _parse_dt(s):
    if not s:
        return None
    if isinstance(s, datetime):
        return s if s.tzinfo else s.replace(tzinfo=timezone.utc)
    s = str(s)
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ",
                "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(s, fmt)
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def _days_since(dt, now):
    if not dt:
        return None
    return (now - dt).days


def _deal_side(deal):
    opt = _cf_option_id(deal, CF_DEAL_SIDE)
    if opt == OPT_BUY:
        return "BUY"
    if opt == OPT_SELL:
        return "SELL"
    return None


def _deal_type(deal):
    dt = deal.get("deal_type")
    if isinstance(dt, dict):
        dt = dt.get("name") or dt.get("type") or ""
    return str(dt).strip().lower() if dt else ""


# Sell-deal roles (same rule as Blockbook/syndicate-dash): the primary
# contact is the seller; people at the primary's firm are sellers too; any
# other linked person is the buyer (1:1 match). Rainmaker/Gracia staff get
# no role. _build_brief_html points _ROLE_PEOPLE_BY_ID at its people_by_id
# so the primary contact resolves to the full people.json record.
ROLE_STAFF_DOMAINS = frozenset({"rainmakersecurities.com", "graciagroup.com"})
ROLE_FREE_MAIL_DOMAINS = frozenset({
    "gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "icloud.com", "me.com",
    "aol.com", "proton.me", "protonmail.com", "live.com", "msn.com",
})
_ROLE_PEOPLE_BY_ID = {}


def _role_emails(p):
    """Every lowercased email on a person record/snapshot."""
    if not isinstance(p, dict):
        return []
    out = []
    raw = [p.get("email")]
    emails = p.get("emails") or []
    if isinstance(emails, list):
        raw += [e.get("address") if isinstance(e, dict) else e for e in emails]
    for e in raw:
        if isinstance(e, str) and "@" in e:
            e = e.strip().lower()
            if e not in out:
                out.append(e)
    return out


def _role_domains(p):
    return {e.rsplit("@", 1)[1] for e in _role_emails(p)}


def _deal_primary_id(deal):
    pid = _normalize_id(deal.get("primary_contact_id"))
    if pid is None:
        pc = deal.get("primary_contact") or {}
        if isinstance(pc, dict):
            pid = _normalize_id(pc.get("id"))
    return pid


def _deal_primary_record(deal, pid):
    """The primary contact as a merged dict: people.json record (when
    loaded), then the deal's people entry, then the primary_contact
    snapshot -- earlier sources win per field."""
    rec = {}
    sources = [(_ROLE_PEOPLE_BY_ID or {}).get(pid)]
    for p in deal.get("people") or []:
        if isinstance(p, dict) and _normalize_id(p.get("id")) == pid:
            sources.append(p)
    pc = deal.get("primary_contact")
    if isinstance(pc, dict) and _normalize_id(pc.get("id")) == pid:
        sources.append(pc)
    for src in sources:
        if isinstance(src, dict):
            for k, v in src.items():
                if v not in (None, "", []) and k not in rec:
                    rec[k] = v
    return rec


def _sell_deal_role(deal, person):
    """" (s)" / " (b)" / "" for a person on a Sell deal, or None when the
    deal has no primary contact (caller keeps the legacy behavior)."""
    if _role_domains(person) & ROLE_STAFF_DOMAINS:
        return ""
    primary_id = _deal_primary_id(deal)
    if primary_id is None:
        return None
    if _normalize_id((person or {}).get("id")) == primary_id:
        return " (s)"
    primary = _deal_primary_record(deal, primary_id)
    p_cid = _normalize_id((person or {}).get("company_id"))
    pr_cid = _normalize_id(primary.get("company_id"))
    if p_cid is not None and pr_cid is not None:
        if p_cid == pr_cid:
            return " (s)"
    elif (_role_domains(person) - ROLE_FREE_MAIL_DOMAINS) & (_role_domains(primary) - ROLE_FREE_MAIL_DOMAINS):
        return " (s)"
    return " (b)"


def _buyer_seller_annotation(deal, person):
    if deal is None:
        return ""
    if _deal_side(deal) == "SELL" or _deal_type(deal) == "sell":
        role = _sell_deal_role(deal, person)
        if role is not None:
            return role
    cid = _normalize_id(_company_id(deal))
    if person and cid is not None:
        if cid in _cf_option_ids(person, CF_PERSON_BUY_INTERESTS):
            return " (b)"
        if cid in _cf_option_ids(person, CF_PERSON_SELL_INTERESTS):
            return " (s)"
    # No buy-side fallback per spec; sell-side falls back to either the
    # custom-field deal side (canonical for this org) or the built-in
    # deal_type string.
    if _deal_side(deal) == "SELL" or _deal_type(deal) == "sell":
        return " (s)"
    return ""


def _person_role(deal, person):
    annot = _buyer_seller_annotation(deal, person)
    if annot == " (b)":
        return "buyer"
    if annot == " (s)":
        return "seller"
    return None


def _iqf_cell(person, deal):
    if _person_role(deal, person) == "seller":
        return '<span style="color:#6b7280;">—</span>'
    return _colorize_symbol(_person_iqf(person))


def _cef_cell(person, deal):
    if _person_role(deal, person) == "buyer":
        return '<span style="color:#6b7280;">—</span>'
    return _colorize_symbol(_person_cef(person))


def _split_contacts_by_role(people, deal):
    people = [p for p in people if isinstance(p, dict)]
    if not people:
        return None, None

    buyer = None
    seller = None
    unresolved = []
    for p in people:
        role = _person_role(deal, p)
        if role == "buyer":
            if buyer is None:
                buyer = p
        elif role == "seller":
            if seller is None:
                seller = p
        else:
            unresolved.append(p)

    if buyer is not None or seller is not None:
        return buyer, seller

    is_sell = _deal_side(deal) == "SELL" or _deal_type(deal) == "sell"

    if len(unresolved) == 1:
        if is_sell:
            return None, unresolved[0]
        return unresolved[0], None

    primary_id = _normalize_id(deal.get("primary_contact_id"))
    if primary_id is None:
        pc = deal.get("primary_contact") or {}
        if isinstance(pc, dict):
            primary_id = _normalize_id(pc.get("id"))
    if primary_id is not None:
        primary = next(
            (p for p in unresolved
             if _normalize_id(p.get("id")) == primary_id),
            None,
        )
        if primary is not None:
            other = next((p for p in unresolved if p is not primary), None)
            if is_sell:
                return other, primary
            return primary, other

    return unresolved[0], unresolved[1] if len(unresolved) > 1 else None


def _single_contact_cell(person, deal, company, interactive=False):
    if not isinstance(person, dict):
        return ""
    n, e = _person_name_email(person)
    if not n and not e:
        return ""
    cell = _contact_cell(n, email=e, person_id=person.get("id"),
                         interactive=interactive)
    env = _envelope_link(deal, person, company, interactive=interactive)
    if env:
        cell = f"{cell}{env}"
    return cell


def _stack2(top, bottom):
    if not top and not bottom:
        return ""
    return (
        f'<div style="margin-bottom:8px;">{top or "&nbsp;"}</div>'
        f'<div style="margin-bottom:0;">{bottom or "&nbsp;"}</div>'
    )


def _stacked_contact_cell(buyer, seller, deal, company, interactive=False):
    top = _single_contact_cell(buyer, deal, company, interactive=interactive) if buyer else ""
    bottom = _single_contact_cell(seller, deal, company, interactive=interactive) if seller else ""
    return _stack2(top, bottom)


def _stacked_iqf_cell(buyer, seller, deal):
    if buyer:
        top = _iqf_cell(buyer, deal)
        if not top:
            top = _colorize_symbol("✗")
    else:
        top = ""
    bottom = '<span style="color:#6b7280;">—</span>' if seller else ""
    return _stack2(top, bottom)


def _stacked_agreement_cell(deal, buyer, seller):
    opt = _cf_option_id(deal, CF_AGENT_AGREEMENT)
    if opt == OPT_AGENT_YES_SELLSIDE:
        return _stack2("", _colorize_symbol("✓"))
    if opt == OPT_AGENT_YES_BUYSIDE:
        return _stack2(_colorize_symbol("✓"), "")
    return ""


def _stacked_cef_cell(buyer, seller):
    top = '<span style="color:#6b7280;">—</span>' if buyer else ""
    bottom = _colorize_symbol(_person_cef(seller)) if seller else ""
    return _stack2(top, bottom)


def _deal_structure_label(deal):
    return STRUCTURE_LABELS.get(_cf_option_id(deal, CF_STRUCTURE), "")


def _stage_id(deal):
    stage = deal.get("deal_stage") or {}
    sid = stage.get("id") if isinstance(stage, dict) else None
    if sid is None:
        sid = deal.get("deal_stage_id")
    try:
        return int(sid) if sid is not None else None
    except (TypeError, ValueError):
        return None


def _company_id(deal):
    co = deal.get("company") or {}
    if isinstance(co, dict):
        return co.get("id") or deal.get("company_id")
    return deal.get("company_id")


def _company_name(deal):
    co = deal.get("company") or {}
    if isinstance(co, dict):
        return co.get("name") or deal.get("company_name") or "(unknown)"
    return deal.get("company_name") or "(unknown)"


def _person_name_email(p):
    if not isinstance(p, dict):
        return "", ""
    name = p.get("name") or " ".join(
        x for x in (p.get("first_name"), p.get("last_name")) if x
    ).strip()
    email = p.get("email")
    if not email:
        emails = p.get("emails") or []
        if isinstance(emails, list) and emails:
            first = emails[0]
            email = first.get("address") if isinstance(first, dict) else first
    return name or "", email or ""


def _person_first_name(p):
    if not isinstance(p, dict):
        return ""
    fn = p.get("first_name")
    if fn:
        return fn
    name = p.get("name") or ""
    return name.split()[0] if name else ""


def _person_iqf(p):
    return IQF_LABELS.get(_cf_option_id(p, CF_IQF), "")


def _person_cef(p):
    return CEF_LABELS.get(_cf_option_id(p, CF_CEF), "")


def _person_email(p):
    if not isinstance(p, dict):
        return ""
    email = p.get("email")
    if not email:
        emails = p.get("emails") or []
        if isinstance(emails, list) and emails:
            first = emails[0]
            email = first.get("address") if isinstance(first, dict) else first
    if not isinstance(email, str):
        return ""
    return email.strip()


def _person_full_name(p):
    if not isinstance(p, dict):
        return ""
    n = p.get("full_name") or p.get("name")
    if n:
        return n
    parts = [p.get("first_name"), p.get("last_name")]
    return " ".join(x for x in parts if x).strip()


def _has_tag(person, tag_id):
    tags = person.get("predefined_contacts_tag_ids") or []
    if not isinstance(tags, list):
        return False
    for t in tags:
        try:
            if int(t) == tag_id:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _primary_contact(deal):
    pc = deal.get("primary_contact") or deal.get("person") or {}
    if isinstance(pc, list):
        pc = pc[0] if pc else {}
    return pc if isinstance(pc, dict) else {}


def _deal_people(deal, people_by_id):
    out = []
    seen = set()
    raw = deal.get("people") or []
    if isinstance(raw, list) and raw:
        for p in raw:
            if not isinstance(p, dict):
                continue
            pid = _normalize_id(p.get("id"))
            full = people_by_id.get(pid) if pid is not None else None
            chosen = full or p
            key = pid if pid is not None else id(chosen)
            if key in seen:
                continue
            seen.add(key)
            out.append(chosen)
    else:
        for pid in (deal.get("person_ids") or []):
            npid = _normalize_id(pid)
            full = people_by_id.get(npid) if npid is not None else None
            if not full or npid in seen:
                continue
            seen.add(npid)
            out.append(full)
    return out


def _build_crm_updates(interactive):
    items = _load_pending_updates()
    today_s = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    pending, awaiting = [], []
    for key, it in items.items():
        st = (it.get("status") or "pending").lower()
        rec = dict(it)
        rec["_key"] = key
        rec["_calc"] = _compute_update(it)
        if st == "pending":
            snooze = it.get("snoozed_until") or ""
            if snooze and snooze > today_s:
                continue
            pending.append(rec)
        elif st == "written" and not it.get("pps_confirmed"):
            snooze = it.get("snoozed_until") or ""
            if snooze and snooze > today_s:
                continue
            rec["_needs_lookup"] = not it.get("written_pps")
            awaiting.append(rec)
    pending.sort(key=lambda r: r.get("date") or "", reverse=True)
    seen_cos = set()
    deduped = []
    for r in pending:
        cid = r.get("co_id")
        if cid and cid in seen_cos:
            continue
        if cid:
            seen_cos.add(cid)
        deduped.append(r)
    pending = deduped
    awaiting.sort(key=lambda r: r.get("date") or "", reverse=True)
    return pending, awaiting


CRM_LR_VAL_FIELD = "custom_label_3790429"
CRM_LR_PPS_FIELD = "custom_label_3064363"
CRM_LR_DATE_FIELD = "custom_label_3826032"
CRM_LR_SERIES_FIELD = "custom_label_3914626"
CRM_CATALYST_FIELD = "custom_label_3999603"
CRM_ORG_TYPE_FIELD = "custom_label_625142"
CRM_ORG_TYPE_TRADED_ISSUER = 5103523


def _handle_crm_post(body):
    """Write one queued valuation update to Pipeline. POST only."""
    def _fail(msg, code=400):
        return {"statusCode": code,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": msg})}

    key = body.get("key")
    if not key:
        return _fail("missing key")

    items = _load_pending_updates()
    item = items.get(key)
    if not item:
        return _fail("item not found in queue")
    _st = (item.get("status") or "pending").lower()
    if _st != "pending" and not (_st == "written" and not item.get("pps_confirmed")):
        return _fail("item already posted")

    co_id = item.get("co_id")
    if not co_id:
        return _fail("item has no company id")

    try:
        jwt = get_jwt()
    except Exception as e:
        return _fail(f"could not load JWT: {e}", 500)

    # Re-read the live record so we never write from a stale snapshot.
    cur = call_pipeline_api("GET", f"/companies/{co_id}.json", jwt=jwt)
    if cur.get("status") != 200 or not isinstance(cur.get("data"), dict):
        return _fail(f"could not read company {co_id}: {cur.get('status')}", 500)
    record = cur["data"]
    cur_cf = record.get("custom_fields") or {}

    fresh = dict(item)
    fresh["cur_lr_val"] = cur_cf.get(CRM_LR_VAL_FIELD)
    fresh["cur_lr_pps"] = cur_cf.get(CRM_LR_PPS_FIELD)
    calc = _compute_update(fresh)

    typed_pps = _pu_float(body.get("pps"))
    pps_to_write = typed_pps if typed_pps else calc["new_pps"]
    pps_is_estimate = (typed_pps is None and calc["pps_source"] == "derived")

    series_in = (body.get("series") or "").strip()

    fields = {}
    if calc["new_val_bn"]:
        fields[CRM_LR_VAL_FIELD] = round(calc["new_val_bn"], 4)
    if pps_to_write:
        fields[CRM_LR_PPS_FIELD] = round(pps_to_write, 4)
    if item.get("date"):
        fields[CRM_LR_DATE_FIELD] = item["date"]
    if series_in:
        fields[CRM_LR_SERIES_FIELD] = series_in

    catalyst = (item.get("catalyst") or "").strip()
    if catalyst and pps_is_estimate:
        catalyst = f"{catalyst} - PPS Estimated"
    if catalyst:
        fields[CRM_CATALYST_FIELD] = catalyst

    org = cur_cf.get(CRM_ORG_TYPE_FIELD)
    org_list = list(org) if isinstance(org, list) else ([org] if org else [])
    org_ids = []
    for o in org_list:
        try:
            org_ids.append(int(o))
        except (TypeError, ValueError):
            pass
    if CRM_ORG_TYPE_TRADED_ISSUER not in org_ids:
        org_ids.append(CRM_ORG_TYPE_TRADED_ISSUER)
        fields[CRM_ORG_TYPE_FIELD] = org_ids

    if not fields:
        return _fail("nothing to write")

    res = call_pipeline_api("PUT", f"/companies/{co_id}.json",
                            {"company": {"custom_fields": fields}}, jwt=jwt)
    if res.get("status") != 200:
        return _fail(f"Pipeline write failed: {res.get('status')} {res.get('data')}", 500)

    item["status"] = "written"
    item["written_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    for k2, it2 in items.items():
        if k2 == key:
            continue
        if it2.get("co_id") == co_id and (it2.get("status") or "pending").lower() == "pending":
            it2["status"] = "superseded"
    item["written_val_bn"] = fields.get(CRM_LR_VAL_FIELD)
    item["written_pps"] = fields.get(CRM_LR_PPS_FIELD)
    item["pps_estimated"] = bool(pps_is_estimate)
    if pps_to_write and not pps_is_estimate:
        item["pps_confirmed"] = True
    items[key] = item
    try:
        _log_completion("kate", "valuation_posted", key)
    except Exception:
        pass
    try:
        boto3.client("s3").put_object(
            Bucket=S3_BUCKET, Key="pending-updates.json",
            Body=json.dumps({"items": items}, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as e:
        return {"statusCode": 200,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": True,
                                    "warning": f"CRM written but queue not updated: {e}"})}

    return {"statusCode": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True})}


def _save_pending_updates(items):
    boto3.client("s3").put_object(
        Bucket=S3_BUCKET, Key="pending-updates.json",
        Body=json.dumps({"items": items}, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def _handle_crm_snooze(body):
    key = body.get("key")
    items = _load_pending_updates()
    item = items.get(key)
    if not item:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "item not found"})}
    until = (datetime.now(timezone.utc) + timedelta(days=7)).strftime("%Y-%m-%d")
    item["snoozed_until"] = until
    items[key] = item
    try:
        _save_pending_updates(items)
    except Exception as e:
        return {"statusCode": 500, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": f"save failed: {e}"})}
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True, "snoozed_until": until})}


COMPLETIONS_KEY = "daily-brief-completions.json"


def _load_completions():
    """Read the completions log {date: {owner: [events]}}. Never raises."""
    try:
        obj = boto3.client("s3").get_object(Bucket=S3_BUCKET, Key=COMPLETIONS_KEY)
        data = json.loads(obj["Body"].read().decode("utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _log_completion(owner, kind, key, done=True):
    """Append (or on done=False remove) a completion event for today."""
    owner = (owner or "chad").lower()
    if owner not in ("chad", "kate"):
        owner = "chad"
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    data = _load_completions()
    day = data.setdefault(today, {})
    events = day.setdefault(owner, [])
    events = [e for e in events if not (e.get("kind") == kind and e.get("key") == key)]
    if done:
        events.append({"kind": kind, "key": key,
                       "at": datetime.now(timezone.utc).strftime("%H:%M")})
    day[owner] = events
    # keep 60 days
    for d in sorted(data.keys())[:-60]:
        data.pop(d, None)
    boto3.client("s3").put_object(
        Bucket=S3_BUCKET, Key=COMPLETIONS_KEY,
        Body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


TODOS_KEY = "daily-brief-todos.json"
TODOS_SEED = [
    "Prepare large mailing for Gecko",
    "Call Matvei about Apptronik",
    "Fix security flaw",
    "Work on Radiant for Grant, set up call",
]


def _save_todos(data):
    boto3.client("s3").put_object(
        Bucket=S3_BUCKET, Key=TODOS_KEY,
        Body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def _load_todos():
    """Read the to-do list {"items": [...]}. Never raises; seeds on first load."""
    try:
        obj = boto3.client("s3").get_object(Bucket=S3_BUCKET, Key=TODOS_KEY)
    except Exception as e:
        code = ((getattr(e, "response", None) or {}).get("Error") or {}).get("Code")
        if code not in ("NoSuchKey", "404") and "NoSuchKey" not in str(e):
            return {"items": []}
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        data = {"items": [{"id": uuid.uuid4().hex, "text": t, "done": False,
                           "created": today, "done_at": None} for t in TODOS_SEED]}
        try:
            _save_todos(data)
        except Exception:
            pass
        return data
    try:
        data = json.loads(obj["Body"].read().decode("utf-8"))
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return {"items": []}
        return {"items": [i for i in items if isinstance(i, dict) and i.get("id")]}
    except Exception:
        return {"items": []}


def _handle_todo(body):
    def err(code, msg):
        return {"statusCode": code, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": msg})}
    op = body.get("op")
    data = _load_todos()
    items = data["items"]
    if op == "add":
        text = str(body.get("text") or "").strip()
        if not text:
            return err(400, "missing text")
        if len(text) > 300:
            return err(400, "text too long (max 300 chars)")
        items.append({"id": uuid.uuid4().hex, "text": text, "done": False,
                      "created": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                      "done_at": None})
    elif op in ("toggle", "delete"):
        tid = str(body.get("id") or "")
        item = next((i for i in items if i.get("id") == tid), None)
        if not tid or item is None:
            return err(400, "unknown id")
        if op == "toggle":
            done = body.get("done")
            if not isinstance(done, bool):
                return err(400, "done must be true or false")
            item["done"] = done
            item["done_at"] = (datetime.now(timezone.utc).strftime("%Y-%m-%d")
                               if done else None)
        else:
            items.remove(item)
    else:
        return err(400, "unknown op")
    try:
        _save_todos(data)
    except Exception as e:
        return err(500, f"save failed: {e}")
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True, "items": items})}


def _handle_row_done(body):
    key = body.get("key") or ""
    if not key:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "missing key"})}
    try:
        _log_completion(body.get("owner"), "row", key, done=bool(body.get("done", True)))
    except Exception as e:
        return {"statusCode": 500, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": f"log failed: {e}"})}
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True})}


def _handle_lead_email(body):
    """Kate found a new work email: move old email -> email2, set new email,
    mark Email Status In Progress, log completion."""
    def _fail(msg, code=400):
        return {"statusCode": code, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": msg})}
    pid = str(body.get("person_id") or "").strip()
    new_email = (body.get("email") or "").strip()
    if not pid.isdigit():
        return _fail("missing person_id")
    if "@" not in new_email or "." not in new_email.split("@")[-1]:
        return _fail("enter a valid email address")
    try:
        jwt = get_jwt()
    except Exception as e:
        return _fail(f"token error: {e}", 500)
    cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
    if cur.get("status") != 200:
        return _fail(f"Pipeline read failed: {cur.get('status')}", 502)
    old_email = (cur["data"].get("email") or "").strip()
    person = {"email": new_email,
              "custom_fields": {CF_EMAIL_STATUS: 4923706}}
    if old_email and old_email.lower() != new_email.lower():
        person["email2"] = old_email
    res = call_pipeline_api("PUT", f"/people/{pid}.json", {"person": person}, jwt=jwt)
    if res.get("status") != 200:
        return _fail(f"Pipeline write failed: {res.get('status')} {res.get('data')}", 502)
    try:
        _log_completion("kate", "email_updated", f"person:{pid}")
    except Exception:
        pass
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True})}


def _handle_crm_delete(body):
    key = body.get("key")
    items = _load_pending_updates()
    item = items.get(key)
    if not item:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "item not found"})}
    item["status"] = "dismissed"
    item["dismissed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    items[key] = item
    try:
        _log_completion("kate", "valuation_deleted", key)
    except Exception:
        pass
    try:
        _save_pending_updates(items)
    except Exception as e:
        return {"statusCode": 500, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": f"save failed: {e}"})}
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True})}


def _handle_crm_confirm(body):
    """Write only the confirmed PPS for an already-posted item. POST only."""
    def _fail(msg, code=400):
        return {"statusCode": code, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": msg})}
    key = body.get("key")
    if not key:
        return _fail("missing key")
    pps = _pu_float(body.get("pps"))
    if not pps:
        return _fail("enter a PPS value first")
    items = _load_pending_updates()
    item = items.get(key)
    if not item:
        return _fail("item not found in queue")
    co_id = item.get("co_id")
    if not co_id:
        return _fail("item has no company id")
    try:
        jwt = get_jwt()
    except Exception as e:
        return _fail(f"could not load JWT: {e}", 500)
    res = call_pipeline_api("PUT", f"/companies/{co_id}.json",
                            {"company": {"custom_fields":
                             {CRM_LR_PPS_FIELD: round(pps, 4)}}}, jwt=jwt)
    if res.get("status") != 200:
        return _fail(f"Pipeline write failed: {res.get('status')} {res.get('data')}", 500)
    item["written_pps"] = round(pps, 4)
    item["pps_confirmed"] = True
    item["pps_estimated"] = False
    item["pps_confirmed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    items[key] = item
    try:
        _save_pending_updates(items)
    except Exception as e:
        return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": True,
                                    "warning": f"PPS written but queue not updated: {e}"})}
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True})}


def _load_pending_updates():
    """Read the valuation-scanner update queue. Never raises."""
    try:
        s3 = boto3.client("s3")
        obj = s3.get_object(Bucket=S3_BUCKET, Key="pending-updates.json")
        data = json.loads(obj["Body"].read())
        return data.get("items") or {}
    except Exception:
        return {}


def _pu_float(v):
    try:
        if v in (None, ""):
            return None
        return float(str(v).replace("$", "").replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def _compute_update(item):
    """Work out what would be written for one queue item."""
    val_usd = _pu_float(item.get("valuation_usd"))
    new_val_bn = val_usd / 1e9 if val_usd else None

    reported_pps = _pu_float(item.get("pps_usd"))
    cur_val = _pu_float(item.get("cur_lr_val"))
    cur_pps = _pu_float(item.get("cur_lr_pps"))
    raise_usd = _pu_float(item.get("raise_amount_usd"))

    new_pps = None
    pps_source = "none"
    if reported_pps:
        new_pps = reported_pps
        pps_source = "reported"
    elif val_usd and cur_val and cur_pps and cur_val > 0:
        basis_usd = val_usd
        if raise_usd and raise_usd < val_usd:
            basis_usd = val_usd - raise_usd
        new_pps = cur_pps * (basis_usd / 1e9) / cur_val
        pps_source = "derived"

    return {
        "new_val_bn": new_val_bn,
        "new_pps": new_pps,
        "pps_source": pps_source,
        "cur_val": cur_val,
        "cur_pps": cur_pps,
    }


def _fetch_json(s3, key):
    obj = s3.get_object(Bucket=S3_BUCKET, Key=key)
    return json.loads(obj["Body"].read())


# ── Deal visibility (Pipeline deal field "Visibility") ──────────────────────
# Blank/unknown = All Investors. Private and Interested-only deals never go out in
# the weekly or news mailer; Chad's own brief shows them with a small tag.
VISIBILITY_FIELD = "custom_label_4013323"
VIS_ALL = 7223456          # "All Investors"
VIS_INTERESTED = 7223457   # "Interested investors only"
VIS_PRIVATE = 7223458      # "Private"
VIS_NO_MAILER = (VIS_INTERESTED, VIS_PRIVATE)
VIS_LABELS = {VIS_INTERESTED: "Interested only", VIS_PRIVATE: "Private"}
VISIBILITY_OVERRIDES_KEY = "visibility-overrides.json"
_VIS_OVERRIDES_TTL = 60
_vis_overrides_cache = {"at": 0.0, "data": None}


def _norm_visibility(v):
    """Pipeline dropdown value (int, "7223458", "7223458.0", [7223458]) -> option id; else VIS_ALL."""
    if isinstance(v, (list, tuple)):
        v = v[0] if v else None
    if v is None or isinstance(v, bool):
        return VIS_ALL
    try:
        n = int(float(str(v).strip()))
    except (TypeError, ValueError, OverflowError):
        return VIS_ALL
    return n if n in VIS_NO_MAILER else VIS_ALL


def _deal_visibility_raw(deal):
    cf = deal.get("custom_fields") if isinstance(deal, dict) else None
    return _norm_visibility((cf or {}).get(VISIBILITY_FIELD) if isinstance(cf, dict) else None)


def _load_visibility_overrides(s3):
    """{str(deal_id): option_id} from visibility-overrides.json, cached 60s. Missing file = {}.
    Any other read/parse error raises (callers fall back)."""
    now = time.time()
    if _vis_overrides_cache["data"] is not None and now - _vis_overrides_cache["at"] < _VIS_OVERRIDES_TTL:
        return _vis_overrides_cache["data"]
    try:
        doc = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=VISIBILITY_OVERRIDES_KEY)["Body"].read())
    except Exception as e:
        code = ((getattr(e, "response", None) or {}).get("Error") or {}).get("Code")
        if code != "NoSuchKey" and "NoSuchKey" not in str(e):
            raise
        doc = {}
    if not isinstance(doc, dict):
        raise ValueError("visibility-overrides.json is not an object")
    data = {str(k): _norm_visibility(v.get("v")) for k, v in doc.items() if isinstance(v, dict)}
    _vis_overrides_cache["at"], _vis_overrides_cache["data"] = now, data
    return data


def _visibility_map(deals, s3):
    """{str(deal_id): option_id} from the deals' own custom_fields, overrides on top (override wins).
    Overrides unreadable -> one log line, custom_fields only. Never raises."""
    out = {}
    for d in deals or []:
        if isinstance(d, dict) and d.get("id") not in (None, ""):
            out[str(_normalize_id(d.get("id")))] = _deal_visibility_raw(d)
    try:
        out.update(_load_visibility_overrides(s3))
    except Exception as e:
        print(f"visibility: overrides unreadable; using deals.json only: {type(e).__name__}")
    return out


def _deal_visibility(deal, vis_map=None):
    did = str(_normalize_id(deal.get("id"))) if isinstance(deal, dict) else ""
    if vis_map is not None and did in vis_map:
        return vis_map[did]
    return _deal_visibility_raw(deal)


def _load_security_names(s3):
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key="security_names.json")
        data = json.loads(obj["Body"].read())
        return {int(k): v for k, v in data.items()}
    except Exception:
        return {}


def get_jwt():
    s3 = boto3.client('s3')
    obj = s3.get_object(Bucket="pipeline-token", Key="pipeline-jwt.json")
    return json.loads(obj['Body'].read())['jwt']


def call_pipeline_api(method, endpoint, payload=None, jwt=None, timeout=15):
    base = "https://api.pipelinecrm.com/api/v3"
    url  = f"{base}{endpoint}"
    headers = {
        "Authorization": f"Bearer {jwt}",
        "Content-Type":  "application/json"
    }
    data = json.dumps(payload).encode() if payload else None
    req  = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return {"status": r.status, "data": json.loads(r.read().decode())}
    except urllib.error.HTTPError as e:
        return {"status": e.code, "data": e.read().decode()}
    except Exception as e:
        return {"status": 500, "data": str(e)}


SYSTEM_NOTE_PREFIXES = (
    "deal stage was changed",
    "stage was changed",
    "stage changed",
    "custom field",
    "deal was created",
    "deal owner was changed",
    "deal owner changed",
    "person was added",
    "person was removed",
    "company was changed",
    "primary contact was changed",
    "deal was updated",
)


def _strip_html(s):
    if not s:
        return ""
    s = re.sub(r'<[^>]+>', '', s)
    s = s.replace("&nbsp;", " ").replace("&amp;", "&")
    s = s.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", '"')
    return s.strip()


def _is_system_note(note):
    if not isinstance(note, dict):
        return False
    raw = note.get("title") or note.get("content") or ""
    cleaned = _strip_html(raw).lower()
    return any(cleaned.startswith(prefix) for prefix in SYSTEM_NOTE_PREFIXES)


def _fetch_person_won_total(person_id, jwt):
    """Pipeline's /people.json list endpoint stubs won_deals_total to 0;
    only /people/<id>.json returns the real computed rollup. Used to
    enrich the top-30 buyers shown in section 5."""
    if person_id in (None, "") or not jwt:
        return None
    endpoint = f"/people/{person_id}.json"
    result = call_pipeline_api("GET", endpoint, jwt=jwt, timeout=3)
    if result.get("status") != 200:
        return None
    data = result.get("data")
    if not isinstance(data, dict):
        return None
    return data.get("won_deals_total")


def _fetch_latest_notes(deal_id, jwt):
    if deal_id in (None, "") or not jwt:
        return []
    endpoint = f"/notes.json?conditions[deal_id]={deal_id}"
    result = call_pipeline_api("GET", endpoint, jwt=jwt, timeout=3)
    if result.get("status") != 200:
        return []
    data = result.get("data")
    if not isinstance(data, dict):
        return []
    entries = data.get("entries") or []
    if not isinstance(entries, list) or not entries:
        return []
    entries = [e for e in entries if not _is_system_note(e)]
    if not entries:
        return []
    epoch = datetime.min.replace(tzinfo=timezone.utc)
    entries.sort(
        key=lambda n: _parse_dt(n.get("created_at")) or epoch,
        reverse=True,
    )
    return entries[:3]


def _latest_activity_cell(notes):
    if not notes:
        return '<span style="color:#9ca3af;">—</span>'
    parts = []
    last = len(notes) - 1
    for i, note in enumerate(notes):
        created = _parse_dt(note.get("created_at"))
        date_str = created.strftime("%m/%d") if created else ""
        body = _strip_html(note.get("title"))
        if not body:
            body = _strip_html(note.get("content"))
        truncated = body[:40]
        if len(body) > 40:
            snippet = truncated + "..."
        else:
            snippet = truncated
        mb = "0" if i == last else "8px"
        parts.append(
            f'<div class="activity-entry" data-row-key-skip="1"'
            f' style="margin-bottom:{mb}; font-size:12px; line-height:1.3;">'
        )
        if date_str:
            parts.append(
                f'<div style="color:#6b7280;">{escape(date_str)}</div>'
            )
        parts.append(f'<div class="activity-snippet">{escape(snippet)}</div>')
        parts.append(
            '<div class="activity-full" style="display:none;">'
            f'{escape(body)}</div>'
        )
        parts.append('</div>')
    return "".join(parts)


def _fmt_price(v):
    if v is None:
        return ""
    return f"${v:,.2f}"


def _deal_title(d):
    return d.get("name") or d.get("title") or f"Deal {d.get('id', '')}"


# Visibility map for Chad's own brief; _build_brief_html sets it per render.
_BRIEF_VIS_MAP = None


def _vis_tag(deal):
    """Small "Private" / "Interested only" tag for Chad's brief; "" for All Investors."""
    label = VIS_LABELS.get(_deal_visibility(deal, _BRIEF_VIS_MAP))
    if not label:
        return ""
    return (' <span style="font-size:11px;font-weight:600;color:#6b7280;border:1px solid #d1d5db;'
            'border-radius:4px;padding:0 4px;white-space:nowrap;">' + escape(label) + "</span>")


def _deal_link(deal, interactive=False):
    did = deal.get("id")
    if did in (None, ""):
        return ""
    s = str(did)
    href = PIPELINE_DEAL_URL.format(escape(s, quote=True))
    if interactive:
        return f'<a href="{href}">{escape(s)}</a>' + _vis_tag(deal)
    return f'<a href="{href}" style="{LINK_STYLE}">{escape(s)}</a>' + _vis_tag(deal)


def _deal_title_link(deal, interactive=False):
    title = _deal_title(deal)
    did = deal.get("id")
    if did in (None, ""):
        return escape(title)
    href = PIPELINE_DEAL_URL.format(escape(str(did), quote=True))
    if interactive:
        return f'<a href="{href}">{escape(title)}</a>' + _vis_tag(deal)
    return f'<a href="{href}" style="{LINK_STYLE_500}">{escape(title)}</a>' + _vis_tag(deal)


def _resolve_person(snapshot, people_by_id):
    if not isinstance(snapshot, dict):
        return {}
    if not people_by_id:
        return snapshot
    pid = _normalize_id(snapshot.get("id"))
    if pid is None:
        return snapshot
    return people_by_id.get(pid) or snapshot


def _envelope_link(deal, person, company, interactive=False):
    if not isinstance(person, dict):
        return ""
    _, email = _person_name_email(person)
    if not email:
        return ""
    if not isinstance(deal, dict):
        deal = {}
    if not isinstance(company, dict):
        company = {}

    side = _deal_side(deal)
    side_word = "sell" if side == "SELL" else "buy" if side == "BUY" else ""
    company_name = company.get("name") or _company_name(deal) or ""
    subject = " ".join(
        p for p in ("Quick question on your", company_name, side_word, "indication")
        if p
    )

    first_name = _person_first_name(person) or _person_full_name(person) or ""
    deal_id = deal.get("id") if deal else ""

    if side == "BUY":
        your_price = _cf_number(deal, CF_GROSS)
        market_price = _cf_number(company, CF_MKT_ASK)
    elif side == "SELL":
        your_price = _cf_number(deal, CF_NET)
        market_price = _cf_number(company, CF_MKT_BID)
    else:
        your_price = None
        market_price = None

    paragraphs = [
        f"Dear {first_name}:",
        "I have a quick question about your indication: "
        f"{TRADES_DEAL_URL.format(deal_id)}",
    ]
    if your_price is not None:
        if market_price is not None:
            paragraphs.append(
                f"I recall your price was {_fmt_price(your_price)} "
                f"and I see the market price is {_fmt_price(market_price)}."
            )
        else:
            paragraphs.append(f"I recall your price was {_fmt_price(your_price)}.")

    if side == "BUY" and _cf_option_id(person, CF_IQF) != OPT_IQF_YES:
        paragraphs.append(
            "I noticed that we don't have an Investor Qualification Form on file. "
            "Can you take a moment to fill this out so that you're all papered up "
            "and ready to close?"
        )
        paragraphs.append(
            f"Entity: {IQF_URL_ENTITY}\r\nNatural person: {IQF_URL_NATURAL}"
        )
    elif side == "SELL" and _cf_option_id(person, CF_CEF) != OPT_CEF_YES:
        paragraphs.append(
            "I have some inquiries but would need this form to move forward. "
            "Can you take a moment to fill it out?"
        )
        paragraphs.append(
            f"Entity: {CEF_URL_ENTITY}\r\nNatural person: {CEF_URL_NATURAL}"
        )

    # Blank line between paragraphs; the Entity / Natural-person links stay
    # together as a single block.
    body = "\r\n\r\n".join(paragraphs)
    if interactive:
        # Open a compose window in Outlook on the web (Microsoft 365) rather
        # than relying on the browser's default mailto handler.
        href = (
            "https://outlook.office.com/mail/deeplink/compose"
            f"?to={quote(email, safe='@')}"
            f"&subject={quote(subject, safe='')}"
            f"&body={quote(body, safe='')}"
        )
        return (
            f'&nbsp;<a href="{escape(href, quote=True)}"'
            ' target="_blank" rel="noopener" title="Email">✉</a>'
        )
    href = (
        f"mailto:{quote(email, safe='@')}"
        f"?subject={quote(subject, safe='')}"
        f"&body={quote(body, safe='')}"
    )
    return (
        f'<a href="{escape(href, quote=True)}"'
        ' style="color:#2563eb; text-decoration:none; margin-left:6px;"'
        ' title="Email">✉</a>'
    )


def _nudge_link(deal_id, interactive=False):
    if not NUDGE_KEY or deal_id in (None, ""):
        return ""
    href = f"{NUDGE_URL}?deal_id={quote(str(deal_id), safe='')}&key={quote(NUDGE_KEY, safe='')}"
    if interactive:
        return (
            f'&nbsp;<a href="{escape(href, quote=True)}"'
            ' target="_blank" rel="noopener"'
            ' title="Nudge client to update or cancel">🔔</a>'
        )
    return (
        f'<a href="{escape(href, quote=True)}"'
        ' style="color:#2563eb; text-decoration:none; margin-left:6px;"'
        ' target="_blank" rel="noopener" title="Nudge client to update or cancel">🔔</a>'
    )


def _contact_cell(name, email=None, person_id=None, interactive=False):
    label = name or email or ""
    if not label:
        return ""
    if person_id in (None, ""):
        return escape(label)
    href = PIPELINE_PERSON_URL.format(escape(str(person_id), quote=True))
    if interactive:
        return f'<a href="{href}">{escape(label)}</a>'
    return f'<a href="{href}" style="{LINK_STYLE_500}">{escape(label)}</a>'


def _email_link(email, interactive=False):
    if not email:
        return ""
    href = f"mailto:{quote(email, safe='@')}"
    if interactive:
        return f'<a href="{escape(href, quote=True)}">{escape(email)}</a>'
    return (
        f'<a href="{escape(href, quote=True)}" style="{LINK_STYLE}">'
        f"{escape(email)}</a>"
    )


def _colorize_symbol(sym):
    if not sym:
        return ""
    if sym == "✓":
        return '<span style="color:#16a34a;">✓</span>'
    if sym == "✗":
        return '<span style="color:#dc2626;">✗</span>'
    return escape(sym)


def _people_cells(people, deal=None, company=None, interactive=False):
    entries = []
    for p in people:
        n, e = _person_name_email(p)
        if not n and not e:
            continue
        contact_link = _contact_cell(n, email=e, person_id=p.get("id"),
                                     interactive=interactive)
        annotation = _buyer_seller_annotation(deal, p) if deal is not None else ""
        envelope = (
            _envelope_link(deal, p, company, interactive=interactive)
            if deal is not None else ""
        )
        cell = contact_link
        if annotation:
            cell = f"{cell}{escape(annotation)}"
        if envelope:
            cell = f"{cell}{envelope}"
        entries.append((
            cell,
            _iqf_cell(p, deal),
            _cef_cell(p, deal),
        ))
    if not entries:
        return "", "", ""
    last = len(entries) - 1
    contact_parts, iqf_parts, cef_parts = [], [], []
    for i, (c, q, ce) in enumerate(entries):
        mb = "0" if i == last else "8px"
        contact_parts.append(
            f'<div style="margin-bottom:{mb}; white-space:nowrap;">{c}</div>'
        )
        iqf_parts.append(f'<div style="margin-bottom:{mb};">{q}</div>')
        cef_parts.append(f'<div style="margin-bottom:{mb};">{ce}</div>')
    return "".join(contact_parts), "".join(iqf_parts), "".join(cef_parts)


def _commission_cell(deal):
    if _cf_option_id(deal, CF_AGENT_AGREEMENT) in AGENT_YES_OPTS:
        return _colorize_symbol("✓")
    return ""


def _header_row(labels, with_checkbox=False, interactive=False):
    n = len(labels)
    pct = 100.0 / n if n else 100.0
    cells = []
    if with_checkbox:
        if interactive:
            cells.append('<th></th>')
        else:
            cells.append(f'<th style="width:32px; {TH_BASE}"></th>')
    for lbl in labels:
        if isinstance(lbl, (list, tuple)):
            inner = "".join(
                f'<div style="line-height:1.3;">{escape(line)}</div>'
                for line in lbl
            )
        else:
            inner = escape(lbl)
        if interactive:
            cells.append(f'<th>{inner}</th>')
        else:
            style = f"width:{pct:.4f}%; {TH_BASE}"
            cells.append(f'<th style="{style}">{inner}</th>')
    return "<tr>" + "".join(cells) + "</tr>"


def _row_open(section, row_id, interactive):
    if interactive and row_id not in (None, ""):
        key = f"{section}:{row_id}"
        return f'<tr data-row-key="{escape(key, quote=True)}">'
    return "<tr>"


def _email_update_td(section, pid, interactive):
    if not interactive or pid in (None, ""):
        return ""
    key = f"{section}:{pid}"
    return (
        '<td style="white-space:nowrap;">'
        f'<input type="email" class="lead-email" data-row-key="{escape(key, quote=True)}"'
        f' data-person-id="{escape(str(pid), quote=True)}" placeholder="new work email"'
        ' style="font-family:inherit; font-size:12px; width:190px; padding:3px 6px;'
        ' border:1px solid #d1d5db; border-radius:6px;" />'
        f' <button type="button" class="lead-email-update" data-row-key="{escape(key, quote=True)}"'
        ' style="padding:3px 10px; border-radius:999px; cursor:pointer;'
        ' border:1px solid #b8c2cc; background:#CCDBEA; font-family:inherit;'
        ' font-size:12px; font-weight:500;">Update</button>'
        '</td>'
    )


def _checkbox_td(section, row_id, interactive, dismiss_days=None):
    if not interactive or row_id in (None, ""):
        return ""
    key = f"{section}:{row_id}"
    if dismiss_days:
        return (
            '<td>'
            f'<input type="checkbox" class="row-dismiss"'
            f' data-row-key="{escape(key, quote=True)}"'
            f' data-dismiss-days="{int(dismiss_days)}" />'
            '</td>'
        )
    return (
        '<td>'
        f'<select class="row-snooze" data-row-key="{escape(key, quote=True)}"'
        ' style="font-family:inherit; font-size:11px; color:#6b7280;'
        ' border:1px solid #d1d5db; border-radius:6px; padding:2px;'
        ' background:#fff;">'
        '<option value="" selected>&ndash;</option>'
        '<option value="1">1d</option>'
        '<option value="3">3d</option>'
        '<option value="7">1w</option>'
        '<option value="30">30d</option>'
        '</select>'
        '</td>'
    )


def _td(content, extra="", interactive=False):
    if interactive:
        if extra:
            return f'<td style="{extra.lstrip()}">{content}</td>'
        return f'<td>{content}</td>'
    style = TD_STYLE + extra
    return f'<td style="{style}">{content}</td>'


def _section_heading(text, interactive=False):
    if interactive:
        return f'<h2>{escape(text)}</h2>'
    return f'<h2 style="{H2_STYLE}">{escape(text)}</h2>'


def _section_open(key, text, interactive):
    """Open a dismissable section wrapper. Emits the wrapper div and the
    section heading. The renderer must close with _section_close() once
    the section's table/fallback markup has been appended."""
    hide_btn = ""
    if interactive:
        hide_btn = (
            '<button type="button" class="section-hide"'
            ' title="Hide this section"'
            ' style="float:right; background:none; border:none; cursor:pointer;'
            ' color:#9ca3af; font-size:18px; line-height:1; padding:4px 8px;'
            ' font-family:inherit;">&times;</button>'
        )
        return (
            f'<div class="section" data-section-key="{escape(key, quote=True)}">'
            f'<h2>{hide_btn}{escape(text)}</h2>'
        )
    return (
        f'<div class="section" data-section-key="{escape(key, quote=True)}">'
        f'<h2 style="{H2_STYLE}">{hide_btn}{escape(text)}</h2>'
    )


def _section_close():
    return "</div>"


def _muted_p(text, interactive=False):
    if interactive:
        return f'<p>{escape(text)}</p>'
    return f'<p style="{SUB_SUMMARY_STYLE}">{escape(text)}</p>'


def _open_table(interactive=False):
    if interactive:
        return '<table>'
    return f'<table style="{TABLE_STYLE}">'


def _ticket_compat(buy, sell):
    buy_min = _cf_number(buy, CF_TICKET_MIN) or 0
    sell_min = _cf_number(sell, CF_TICKET_MIN) or 0
    bm = _cf_number(buy, CF_TICKET_MAX)
    sm = _cf_number(sell, CF_TICKET_MAX)
    buy_max = bm if bm is not None else float("inf")
    sell_max = sm if sm is not None else float("inf")
    lo = max(buy_min, sell_min)
    hi = min(buy_max, sell_max)
    if lo <= hi:
        return True
    gap = lo - hi
    max_size = max(buy_max, sell_max)
    if max_size == float("inf"):
        return True
    if max_size == 0:
        return False
    return (gap / max_size) <= TICKET_TOLERANCE


def _build_crossed(deals, people_by_id):
    by_co = {}
    for d in deals:
        if _stage_id(d) != STAGE_FIRM:
            continue
        side = _deal_side(d)
        if side not in ("BUY", "SELL"):
            continue
        cid = _company_id(d)
        if cid is None:
            continue
        bucket = by_co.setdefault(cid, {"name": _company_name(d), "buys": [], "sells": []})
        if side == "BUY":
            g = _cf_number(d, CF_GROSS)
            if g is not None:
                bucket["buys"].append((g, d))
        else:
            n = _cf_number(d, CF_NET)
            if n is not None:
                bucket["sells"].append((n, d))

    rows = []
    for co in by_co.values():
        best = None
        for g, buy in co["buys"]:
            buy_structs = _cf_option_ids(buy, CF_STRUCTURE) & set(STRUCTURE_LABELS)
            if not buy_structs:
                continue
            for n, sell in co["sells"]:
                if g < n or n == 0:
                    continue
                sell_structs = _cf_option_ids(sell, CF_STRUCTURE) & set(STRUCTURE_LABELS)
                shared = buy_structs & sell_structs
                if not shared:
                    continue
                if not _ticket_compat(buy, sell):
                    continue
                pct = (g - n) / n * 100
                if best is None or pct > best["pct"]:
                    best = {
                        "company": co["name"],
                        "structure": ", ".join(
                            sorted(STRUCTURE_LABELS[s] for s in shared)
                        ),
                        "buy_price": g,
                        "buy_deal": buy,
                        "buy_primary": _resolve_person(
                            _primary_contact(buy), people_by_id
                        ),
                        "sell_price": n,
                        "sell_deal": sell,
                        "sell_primary": _resolve_person(
                            _primary_contact(sell), people_by_id
                        ),
                        "pct": pct,
                    }
        if best:
            rows.append(best)
    rows.sort(key=lambda r: r["pct"], reverse=True)
    return rows


def _build_tight(deals, companies, people_by_id):
    co_by_id = {c.get("id"): c for c in companies if c.get("id") is not None}
    rows = []
    for d in deals:
        sid = _stage_id(d)
        if sid not in MARKET_STAGES or sid == STAGE_MATCHED:
            continue
        if _cf_option_id(d, CF_NEXUS) != OPT_NEXUS_DIRECT:
            continue
        side = _deal_side(d)
        cid = _company_id(d)
        co = co_by_id.get(cid)
        if not co:
            continue
        co_name = co.get("name") or _company_name(d)
        stage_label = STAGE_LABELS.get(sid, str(sid))
        structure = _deal_structure_label(d)
        if side == "BUY":
            ask = _cf_number(co, CF_MKT_ASK)
            gross = _cf_number(d, CF_GROSS)
            max_size = _cf_number(d, CF_TICKET_MAX)
            big_bid = max_size is not None and max_size >= BIG_BID_MIN
            dist = (ask - gross) / ask if (ask and gross is not None) else None
            near = dist is not None and abs(dist) <= TIGHT_PCT
            if not near and not big_bid:
                continue
            rows.append({
                "company": co_name,
                "side": "BUY",
                "stage": stage_label,
                "structure": structure,
                "your_price": gross,
                "marketplace_price": ask,
                "distance": dist,
                "big_bid": big_bid and not near,
                "_max_size": max_size,
                "deal": d,
                "primary": _resolve_person(_primary_contact(d), people_by_id),
            })
        elif side == "SELL":
            bid = _cf_number(co, CF_MKT_BID)
            net = _cf_number(d, CF_NET)
            if not bid or net is None:
                continue
            dist = (net - bid) / bid
            if abs(dist) <= TIGHT_PCT:
                rows.append({
                    "company": co_name,
                    "side": "SELL",
                    "stage": stage_label,
                    "structure": structure,
                    "your_price": net,
                    "marketplace_price": bid,
                    "distance": dist,
                    "deal": d,
                    "primary": _resolve_person(_primary_contact(d), people_by_id),
                })
    rows.sort(key=lambda r: (
        0 if r["side"] == "SELL" else 1,
        r["distance"] is None,
        r["distance"] if r["distance"] is not None else 0.0,
        -(r.get("_max_size") or 0.0),
    ))
    return rows


def _build_to_close(deals, now, people_by_id, jwt=None):
    rows = []
    for d in deals:
        sid = _stage_id(d)
        if sid not in TO_CLOSE_ALL_STAGES and sid != TO_CLOSE_AGED_STAGE:
            continue
        days = _days_since(_parse_dt(d.get("updated_at")), now)
        days = days if days is not None else 0
        if sid == TO_CLOSE_AGED_STAGE and days < TO_CLOSE_AGE_DAYS:
            continue
        max_s = _cf_number(d, CF_TICKET_MAX)
        min_s = _cf_number(d, CF_TICKET_MIN)
        size = max_s if max_s is not None else min_s
        rows.append({
            "stage": STAGE_LABELS.get(sid, str(sid)),
            "title": _deal_title(d),
            "company": _company_name(d),
            "people": _deal_people(d, people_by_id),
            "days": days,
            "deal": d,
            "_size": size,
            "_sid": sid,
        })
    rows.sort(key=lambda r: (r["_size"] is None, -(r["_size"] or 0.0)))
    # Fetch the most recent note for each displayed deal. Sequential with a
    # short per-call timeout (~3s) so a hung Pipeline API can't block the
    # whole brief; on any error the cell falls back to an em dash.
    for r in rows:
        r["latest_notes"] = _fetch_latest_notes(r["deal"].get("id"), jwt)
    return rows


def _build_to_invoice(deals, now, people_by_id):
    rows = []
    for d in deals:
        if _stage_id(d) != STAGE_SPA_SIGNED:
            continue
        days = _days_since(_parse_dt(d.get("updated_at")), now)
        rows.append({
            "title": _deal_title(d),
            "company": _company_name(d),
            "people": _deal_people(d, people_by_id),
            "days": days if days is not None else 0,
            "deal": d,
        })
    rows.sort(key=lambda r: r["days"], reverse=True)
    return rows


def _build_to_post(deals):
    rows = []
    for d in deals:
        actionable = _cf_option_ids(d, CF_NOTICE) & NOTICE_ACTIONABLE
        if not actionable:
            continue
        has_post = OPT_NOTICE_POST in actionable
        has_update = OPT_NOTICE_UPDATE in actionable
        if has_post and has_update:
            action = "Post / Update"
        elif has_post:
            action = "Post"
        else:
            action = "Update"
        rows.append({"deal": d, "action": action})
    rows.sort(key=lambda r: (_deal_title(r["deal"]) or "").lower())
    return rows


def _post_structure_label(deal):
    opts = _cf_option_ids(deal, CF_STRUCTURE)
    if not opts:
        return "—"
    names = [POST_STRUCTURE_LABELS[o] for o in opts if o in POST_STRUCTURE_LABELS]
    if not names:
        return "—"
    return ", ".join(sorted(names))


def _post_price(deal):
    side = _deal_side(deal)
    if side == "SELL":
        return _cf_number(deal, CF_NET)
    if side == "BUY":
        return _cf_number(deal, CF_GROSS)
    return None


def _fmt_int_or_dash(v):
    if v is None:
        return "—"
    try:
        return f"{int(v):,}"
    except (TypeError, ValueError):
        return "—"


def _fmt_price_or_dash(v):
    if v is None:
        return "—"
    return _fmt_price(v)


def _count_newsletter_recipients(people):
    n = 0
    for p in people:
        if not (_cf_option_ids(p, CF_NEWSLETTER) & NEWSLETTER_OPTS):
            continue
        if not _person_email(p):
            continue
        n += 1
    return n


def _build_priority_leads_no_email(people, deals):
    active_pids = set()
    deals_by_pid = {}
    for d in deals:
        if _stage_id(d) not in ACTIVE_STAGES:
            continue
        pids_in_deal = set()
        pc = d.get("primary_contact") or {}
        if isinstance(pc, dict):
            pid = _normalize_id(pc.get("id"))
            if pid is not None:
                pids_in_deal.add(pid)
        pcid = _normalize_id(d.get("primary_contact_id"))
        if pcid is not None:
            pids_in_deal.add(pcid)
        people_list = d.get("people") or []
        if isinstance(people_list, list):
            for p in people_list:
                if isinstance(p, dict):
                    pid = _normalize_id(p.get("id"))
                    if pid is not None:
                        pids_in_deal.add(pid)
        for pid in pids_in_deal:
            active_pids.add(pid)
            deals_by_pid.setdefault(pid, []).append(d)

    out = []
    for p in people:
        if (p.get("type") or "").strip().lower() != "lead":
            continue
        if _person_email(p):
            continue
        pid = _normalize_id(p.get("id"))
        if pid is None or pid not in active_pids:
            continue
        related = deals_by_pid.get(pid, [])
        companies_seen = []
        seen_company = set()
        for d in related:
            cname = ""
            co = d.get("company")
            if isinstance(co, dict):
                cname = (co.get("name") or "").strip()
            if not cname:
                cname = (d.get("company_name") or "").strip()
            if not cname:
                dname = (d.get("name") or "").strip()
                if dname:
                    cname = dname.split(" - ")[0].split(" – ")[0].strip()
            if not cname or cname in seen_company:
                continue
            seen_company.add(cname)
            companies_seen.append(cname)
        out.append({
            "person_id": pid,
            "name": _person_full_name(p),
            "active_deal_count": len(related),
            "companies": companies_seen,
            "linked_in_url": p.get("linked_in_url") or "",
        })
    out.sort(key=lambda r: (-r["active_deal_count"], r["name"].lower()))
    return out


# ── Leads to Revive ranking ─────────────────────────────────────────────────
# Rank each bouncing/missing-email contact by what they actually did with
# Chad, not just that they sit in the CRM:
#   A Traded  — on a won deal (buyer or seller)
#   B Engaged — on any deal that never closed, or IQF/CEF on file
#   C Vetted  — Whitelist tag, or staff at a firm that traded through others
#   D Cold    — never vetted, no deals on the person or their firm
# deals.json holds live-stage deals only; closed deals come from the
# closed-deals archive syndicate-dash maintains in the same bucket.
CLOSED_DEALS_KEY = "syndicate-dash/deals-closed.json"
WON_STAGE_IDS = {111802, 2379321}
OPT_SEC_PRIORITY_LOW = 6919454       # Low - Small and/or Unlikely to Transact
OPT_SEC_PRIORITY_NONE = 6926715      # None - No cash, shares or interest
LEAD_PERSONAL_TRANSACTOR = {6484810, 6484811}            # Natural Person, Family Office
LEAD_FIRM_TRANSACTOR = {6484808, 6484812, 7037492, 6484815}  # VC/PE, Institution, Hedge Fund, Corporation
LEAD_TIER_LABELS = {"A": "A · Traded", "B": "B · Engaged", "C": "C · Vetted", "D": "D · Cold"}
LEAD_ACTION_FOLLOW = "Follow person"
LEAD_ACTION_REPLACE = "Replace at firm"


def _load_closed_deals(s3):
    """Closed (Won/Lost/Obsolete…) deals, or None when the archive can't be
    read — the ranking then falls back to live deals only."""
    try:
        doc = _fetch_json(s3, CLOSED_DEALS_KEY)
    except Exception:
        return None
    deals = doc.get("deals") if isinstance(doc, dict) else None
    return deals if isinstance(deals, list) else None


def _lead_deal_person_ids(d):
    pids = set()
    pc = d.get("primary_contact") or {}
    if isinstance(pc, dict):
        pid = _normalize_id(pc.get("id"))
        if pid is not None:
            pids.add(pid)
    pcid = _normalize_id(d.get("primary_contact_id"))
    if pcid is not None:
        pids.add(pcid)
    people_list = d.get("people") or []
    if isinstance(people_list, list):
        for p in people_list:
            pid = _normalize_id(p.get("id")) if isinstance(p, dict) else _normalize_id(p)
            if pid is not None:
                pids.add(pid)
    flat = d.get("person_ids") or []
    if isinstance(flat, list):
        for raw in flat:
            pid = _normalize_id(raw)
            if pid is not None:
                pids.add(pid)
    return pids


def _lead_deal_size(d):
    """Purchase size: Max, else Min. Never the native deal value (that is
    the commission)."""
    return _cf_number(d, CF_TICKET_MAX) or _cf_number(d, CF_TICKET_MIN) or 0.0


def _lead_deal_year(d):
    for key in ("closed_time", "updated_at", "created_at"):
        m = re.match(r"\s*(\d{4})", str(d.get(key) or ""))
        if m:
            return int(m.group(1))
    return 0


def _lead_deal_company(d):
    co = d.get("company")
    name = (co.get("name") or "").strip() if isinstance(co, dict) else ""
    return name or (d.get("company_name") or "").strip()


def _fmt_lead_money(v):
    if not v:
        return ""
    if v >= 1e9:
        return f"${v / 1e9:.1f}B"
    if v >= 1e6:
        return f"${v / 1e6:.1f}M".replace(".0M", "M")
    return f"${v / 1e3:.0f}K"


def _lead_deal_history(deals, closed_deals):
    """{person_id: {won, won_size, deals, year, companies}} over live + closed deals."""
    hist = {}
    seen = set()
    for d in list(deals or []) + list(closed_deals or []):
        if not isinstance(d, dict):
            continue
        did = d.get("id")
        if did is not None:
            if did in seen:
                continue
            seen.add(did)
        is_won = _stage_id(d) in WON_STAGE_IDS
        size = _lead_deal_size(d) if is_won else 0.0
        year = _lead_deal_year(d)
        cname = _lead_deal_company(d)
        for pid in _lead_deal_person_ids(d):
            h = hist.setdefault(pid, {"won": 0, "won_size": 0.0, "deals": 0,
                                      "year": 0, "companies": []})
            h["deals"] += 1
            if is_won:
                h["won"] += 1
                h["won_size"] += size
            if year > h["year"]:
                h["year"] = year
            if cname and cname not in h["companies"]:
                h["companies"].append(cname)
    return hist


def _lead_rank(p, hist, firm_won, firm_won_others):
    """(tier, why, action) for one person."""
    npid = _normalize_id(p.get("id"))
    h = hist.get(npid) or {}
    ttypes = _cf_option_ids(p, CF_TRANSACTOR_TYPE)
    sec = _cf_option_id(p, CF_SEC_PRIORITY)
    decision_maker = sec == OPT_SEC_PRIORITY_HIGH
    personal = bool(ttypes & LEAD_PERSONAL_TRANSACTOR)
    firm_type = bool(ttypes & LEAD_FIRM_TRANSACTOR)
    whitelisted = _has_tag(p, TAG_WHITELIST_CONTACT_ESTABLISHED)
    low = sec in (OPT_SEC_PRIORITY_LOW, OPT_SEC_PRIORITY_NONE)
    year = f" · {h['year']}" if h.get("year") else ""
    cos = ", ".join((h.get("companies") or [])[:2])

    if h.get("won"):
        money = _fmt_lead_money(h.get("won_size"))
        why = f"{h['won']} won" + (f" · {money}" if money else "") + year
        if cos:
            why += f" · {cos}"
        tier = "A"
    elif h.get("deals"):
        why = f"{h['deals']} deal{'s' if h['deals'] != 1 else ''}, none closed" + year
        if cos:
            why += f" · {cos}"
        tier = "B"
    elif (_cf_option_id(p, CF_IQF) == OPT_IQF_YES
          or _cf_option_id(p, CF_CEF) == OPT_CEF_YES):
        forms = [n for n, ok in (
            ("IQF", _cf_option_id(p, CF_IQF) == OPT_IQF_YES),
            ("CEF", _cf_option_id(p, CF_CEF) == OPT_CEF_YES)) if ok]
        why = " + ".join(forms) + " on file, no deals"
        tier = "B"
    elif firm_won_others:
        why = f"Firm traded ({firm_won_others} won via colleagues) — contact was staff"
        tier = "C"
    elif whitelisted and not low:
        why = "Vetted contact, no deals"
        tier = "C"
    else:
        why = "Low priority, no deals" if (whitelisted and low) else "Never vetted, no deals"
        tier = "D"

    if tier == "D":
        action = ""
    elif personal or decision_maker:
        action = LEAD_ACTION_FOLLOW
    elif firm_won_others or (firm_type and firm_won):
        action = LEAD_ACTION_REPLACE
    else:
        action = LEAD_ACTION_FOLLOW
    return tier, why, action


def _build_leads_to_revive(people, companies, priority_pids=None,
                           deals=None, closed_deals=None):
    priority_pids = priority_pids or set()
    co_by_id = {c.get("id"): c for c in companies if c.get("id") is not None}
    hist = _lead_deal_history(deals, closed_deals)

    # Won deals per firm (people sharing a company_id), so staff at a firm
    # that traded through someone else are told apart from cold contacts.
    firm_won = {}
    for p in people:
        cid = p.get("company_id")
        if cid is None:
            continue
        won = (hist.get(_normalize_id(p.get("id"))) or {}).get("won", 0)
        if won:
            firm_won[cid] = firm_won.get(cid, 0) + won

    rows_by_pid = {}
    for p in people:
        pid = p.get("id")
        if pid is None:
            continue

        npid = _normalize_id(pid)
        email = _person_email(p)
        bucket1 = (
            (not email)
            and _has_tag(p, TAG_WHITELIST_CONTACT_ESTABLISHED)
            and npid not in priority_pids
        )

        bucket2_reason = None
        for opt in _cf_option_ids(p, CF_EMAIL_STATUS):
            if opt in EMAIL_STATUS_REASONS:
                bucket2_reason = EMAIL_STATUS_REASONS[opt]
                break

        if not bucket1 and not bucket2_reason:
            continue

        reason = REASON_NO_WORK_EMAIL if bucket1 else bucket2_reason

        co = co_by_id.get(p.get("company_id")) or {}
        co_name = co.get("name") or ""
        co_website = co.get("website") or ""

        h = hist.get(npid) or {}
        own_won = h.get("won", 0)
        firm_total = firm_won.get(p.get("company_id"), 0)
        tier, why, action = _lead_rank(p, hist, firm_total, firm_total - own_won)

        rows_by_pid[pid] = {
            "reason": reason,
            "name": _person_full_name(p),
            "person_id": pid,
            "linked_in_url": p.get("linked_in_url") or "",
            "company_name": co_name,
            "company_website": co_website,
            "tier": tier,
            "why": why,
            "action": action,
            "_sort": (
                tier,
                -(h.get("won_size") or 0.0),
                -own_won,
                -(h.get("deals") or 0),
                -(h.get("year") or 0),
                -INVESTOR_LEVEL_RANK.get(_cf_option_id(p, CF_INVESTOR_LEVEL), 0),
                _person_full_name(p).lower(),
            ),
        }

    rows = list(rows_by_pid.values())
    rows.sort(key=lambda r: r["_sort"])
    return rows


def _build_spv_managers_to_warm(people):
    rows = []
    for p in people:
        opt = _cf_option_id(p, CF_TOP_SPV_MANAGER)
        if opt not in SPV_WHITELISTED_OPTS and not (
            opt in SPV_SCREEN_OPTS
            and _cf_option_id(p, CF_SEC_PRIORITY) == OPT_SEC_PRIORITY_HIGH
        ):
            continue
        name = _person_full_name(p) or ""
        rows.append({
            "person_id": p.get("id"),
            "name": name,
            "email": _person_email(p),
            "cef": _person_cef(p),
            "spv_value": SPV_OPT_LABELS.get(opt, ""),
            "sell_count": len(_cf_option_ids(p, CF_PERSON_SELL_INTERESTS)),
            "buy_count": len(_cf_option_ids(p, CF_PERSON_BUY_INTERESTS)),
            "_opt": opt,
        })
    rows.sort(key=lambda r: (
        0 if r["_opt"] == OPT_SPV_BUILD_CONNECTION else 1,
        r["name"].lower(),
    ))
    return rows


# Top-buyers-to-warm ranking signals (higher = better buyer)
SEC_PRIORITY_RANK = {6919452: 3, 6919453: 2, 6919454: 1, 6926715: 0}  # High/Med/Low/None
ENTITY_RANK = {
    6484810: 3, 6484811: 3,            # Natural Person, Family Office
    6484813: 2,                        # Wealth Advisor
    6484812: 1, 7037492: 1, 6484815: 1,  # Institution, Hedge Fund, Corporation
    6484808: 0,                        # VC or PE Fund
}
EXCLUDE_TRANSACTOR = {6577160, 6888332, 6716196, 6484809, 6859893}  # intermediaries/holders/syndicator
INCLUDE_TRANSACTOR = {6484811, 6484810, 7037492, 6484812, 6484813}  # Family Office, Natural Person, Hedge Fund, Institution, Wealth Advisor
INVESTOR_LEVEL_RANK = {6950564: 4, 7209227: 3, 6950563: 2, 7162165: 1, 6950561: 0}  # QP/QC/Accredited/Substantive/Unknown
TICKET_ORDER = [6870210, 6631962, 5014552, 5014555, 5014558, 5014561, 5014564, 5014567, 5014570]  # small -> large

TICKET_LABELS = {
    6870210: "> 100K",
    6631962: "$250K",
    5014552: "- $1M",
    5014555: "$1M - $5M",
    5014558: "$5M - $10M",
    5014561: "$10M - $25M",
    5014564: "$25M - $50M",
    5014567: "$50M - $100M",
    5014570: "$100M +",
}

TRANSACTOR_TYPE_LABELS = {
    6484810: "Natural Person",
    6484811: "Family Office",
    6484813: "Wealth Advisor",
    6484812: "Institution",
    7037492: "Hedge Fund",
    6484808: "VC or PE Fund",
    6484815: "Corporation",
    6484809: "Ex-Employee Holder",
    6716196: "Employee Holder",
    6892622: "Employee Holder - VIP",
    6484814: "SPV Manager",
    6859893: "Syndicator",
    6577160: "Intermediary - Co-Broker",
    6888332: "Intermediary - Foreign Finder",
    6888333: "Intermediary - Other",
}


def _ticket_rank(p):
    ids = _cf_option_ids(p, CF_TICKET_SIZE)
    best = -1
    for i, opt in enumerate(TICKET_ORDER):
        if opt in ids:
            best = i
    return best


def _build_top_buyers_to_warm(people, jwt=None):
    rows = []
    for p in people:
        buy_ids = _cf_option_ids(p, CF_PERSON_BUY_INTERESTS)
        if not buy_ids:
            continue
        ttype_opt = _cf_option_id(p, CF_TRANSACTOR_TYPE)
        ttypes = _cf_option_ids(p, CF_TRANSACTOR_TYPE)
        if not (ttypes & INCLUDE_TRANSACTOR):
            continue
        sec_rank = SEC_PRIORITY_RANK.get(_cf_option_id(p, CF_SEC_PRIORITY), 0)
        entity_rank = max((ENTITY_RANK.get(o, 0) for o in ttypes), default=0)
        level_rank = INVESTOR_LEVEL_RANK.get(_cf_option_id(p, CF_INVESTOR_LEVEL), 0)
        ticket_rank = _ticket_rank(p)
        max_ticket_oid = TICKET_ORDER[ticket_rank] if ticket_rank >= 0 else None
        rows.append({
            "person_id": p.get("id"),
            "name": _person_full_name(p) or "",
            "email": _person_email(p),
            "iqf": _person_iqf(p),
            "buy_count": len(buy_ids),
            "transactor_type": TRANSACTOR_TYPE_LABELS.get(ttype_opt, ""),
            "max_ticket": TICKET_LABELS.get(max_ticket_oid, "") if max_ticket_oid else "",
            "won_deals_total": 0.0,
            "_sort": (-sec_rank, -entity_rank, -level_rank, -ticket_rank, len(buy_ids)),
        })
    rows.sort(key=lambda r: (r["_sort"], r["name"].lower()))
    rows = rows[:30]
    for r in rows:
        live = _fetch_person_won_total(r["person_id"], jwt)
        try:
            r["won_deals_total"] = float(live or 0)
        except (TypeError, ValueError):
            r["won_deals_total"] = 0.0
    return rows


def _build_priority_names(companies, people, security_names):
    """Companies flagged High Priority (Source SPV/Direct Seller), each with the
    count and names of people in the CRM who currently hold that company.

    Holders are keyed by the "holds" dropdown entry id (unique per security),
    which security_names maps to a display name. A flagged company is bridged to
    that entry id by matching the company name to security_names."""
    flagged = {HP_SPV_SELLER, HP_DIRECT_SELLER}
    hold_id_by_name = {}
    for eid, nm in security_names.items():
        if nm:
            hold_id_by_name.setdefault(nm.strip().lower(), eid)
    rows = []
    for co in companies:
        if not (_cf_option_ids(co, CF_COMPANY_HIGH_PRIORITY) & flagged):
            continue
        cid = _normalize_id(co.get("id"))
        name = co.get("name") or f"#{cid}"
        hold_id = hold_id_by_name.get(name.strip().lower())
        if hold_id is None:
            holders = []
        else:
            holders = [
                _person_full_name(p) or ""
                for p in people
                if hold_id in _cf_option_ids(p, CF_PERSON_HOLD_INTERESTS)
            ]
        holders = sorted((h for h in holders if h), key=str.lower)
        rows.append({
            "company_id": cid,
            "name": name,
            "holder_count": len(holders),
            "holders": holders,
        })
    rows.sort(key=lambda r: (-r["holder_count"], r["name"].lower()))
    return rows


def _build_popular_spv_managers(people, security_names):
    buyer_counts = {}
    for p in people:
        for eid in _cf_option_ids(p, CF_PERSON_BUY_INTERESTS):
            buyer_counts[eid] = buyer_counts.get(eid, 0) + 1
    top10 = set(
        sorted(buyer_counts, key=lambda e: buyer_counts[e], reverse=True)[:10]
    )

    rows = []
    for p in people:
        spv_opt = _cf_option_id(p, CF_TOP_SPV_MANAGER)
        if spv_opt not in SPV_WHITELISTED_OPTS:
            continue
        if _cf_option_id(p, CF_NEWSLETTER) == OPT_NEWSLETTER_SUBSCRIBED_WEEKLY:
            continue
        hold_ids = _cf_option_ids(p, CF_PERSON_HOLD_INTERESTS)
        matches = hold_ids & top10
        if not matches:
            continue
        sorted_eids = sorted(
            matches, key=lambda e: buyer_counts.get(e, 0), reverse=True
        )
        holdings = [security_names.get(eid, f"#{eid}") for eid in sorted_eids]
        rows.append({
            "person_id": p.get("id"),
            "name": _person_full_name(p) or "",
            "email": _person_email(p),
            "spv_value": SPV_OPT_LABELS.get(spv_opt, ""),
            "holdings": holdings,
        })
    rows.sort(key=lambda r: (-len(r["holdings"]), r["name"].lower()))
    return rows


QUEUE_H1_STYLE = (
    f"font-family:{FONT_STACK}; font-size:26px; font-weight:700;"
    " color:#111827; letter-spacing:-0.015em;"
    " margin:40px 0 12px 0;"
)
QUEUE_H1_STYLE_TOP = (
    f"font-family:{FONT_STACK}; font-size:26px; font-weight:700;"
    " color:#111827; letter-spacing:-0.015em;"
    " margin:56px 0 12px 0;"
)

TODOS_SHOW_DONE_DAYS = 14

TODOS_JS = """
<script>
(function() {
  const box = document.getElementById("todo-box");
  if (!box) return;
  const showDays = parseInt(box.getAttribute("data-show-days"), 10) || 14;
  let items = [];
  try { items = JSON.parse(box.getAttribute("data-items") || "[]"); } catch (e) {}
  function esc(s) {
    return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;")
      .replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }
  function cutoff() {
    const d = new Date(Date.now() - showDays * 86400000);
    return d.toISOString().slice(0, 10);
  }
  function row(it) {
    const style = it.done ? "text-decoration:line-through; color:#9ca3af;" : "color:#111827;";
    return '<div class="todo-row" data-id="' + esc(it.id) + '" style="display:flex; align-items:center; gap:10px; padding:6px 0; border-bottom:1px solid #f3f4f6;">'
      + '<input type="checkbox" class="todo-check"' + (it.done ? " checked" : "") + ' style="margin:0; flex:0 0 auto;">'
      + '<span style="flex:1 1 auto; font-size:15px; ' + style + '">' + esc(it.text) + '</span>'
      + '<a href="#" class="todo-del" target="_self" title="Delete" style="color:#9ca3af; text-decoration:none; font-size:16px; padding:0 4px;">&times;</a>'
      + '</div>';
  }
  function render() {
    const open = items.filter(i => !i.done);
    const cut = cutoff();
    const done = items.filter(i => i.done && (!i.done_at || i.done_at >= cut));
    const doneOpen = box.querySelector("details.todo-done");
    const wasOpen = doneOpen ? doneOpen.open : false;
    box.querySelector(".todo-open").innerHTML = open.length ? open.map(row).join("")
      : '<div style="font-size:14px; color:#9ca3af; padding:6px 0;">Nothing open.</div>';
    const dw = box.querySelector(".todo-done-wrap");
    dw.innerHTML = done.length
      ? '<details class="todo-done"' + (wasOpen ? " open" : "") + ' style="margin-top:12px;">'
        + '<summary style="cursor:pointer; font-size:13px; color:#6b7280;">Done (' + done.length + ')</summary>'
        + done.map(row).join("") + '</details>'
      : "";
  }
  function post(payload, onFail) {
    return fetch(window.location.pathname + window.location.search, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(Object.assign({ action: "todo" }, payload))
    }).then(r => r.json()).then(d => {
      if (d && d.ok) { items = d.items || []; render(); return true; }
      alert("Failed: " + ((d && d.error) || "unknown error"));
      if (onFail) onFail();
      return false;
    }).catch(e => {
      alert("Failed: " + e);
      if (onFail) onFail();
      return false;
    });
  }
  box.addEventListener("change", function(ev) {
    const cb = ev.target.closest("input.todo-check");
    if (!cb) return;
    const id = cb.closest(".todo-row").getAttribute("data-id");
    const want = cb.checked;
    post({ op: "toggle", id: id, done: want }, () => { cb.checked = !want; });
  });
  box.addEventListener("click", function(ev) {
    const del = ev.target.closest("a.todo-del");
    if (!del) return;
    ev.preventDefault();
    if (!confirm("Delete this to-do?")) return;
    post({ op: "delete", id: del.closest(".todo-row").getAttribute("data-id") });
  });
  const input = box.querySelector("input.todo-input");
  const btn = box.querySelector("button.todo-add");
  function add() {
    const text = input.value.trim();
    if (!text) return;
    btn.disabled = true;
    post({ op: "add", text: text }).then(ok => {
      btn.disabled = false;
      if (ok) input.value = "";
    });
  }
  btn.addEventListener("click", add);
  input.addEventListener("keydown", function(ev) {
    if (ev.key === "Enter") { ev.preventDefault(); add(); }
  });
  render();
})();
</script>
"""


def _render_todos_box():
    """Interactive-only personal to-do box; rendered client-side from data-items."""
    items = _load_todos().get("items", [])
    return (
        f'<div id="todo-box" data-show-days="{TODOS_SHOW_DONE_DAYS}"'
        f' data-items="{escape(json.dumps(items, ensure_ascii=False), quote=True)}">'
        f'<h1 style="{QUEUE_H1_STYLE_TOP}">To-dos</h1>'
        '<div style="border:1px solid #e5e7eb; border-radius:8px;'
        ' padding:12px 18px 16px 18px; margin:0 0 12px 0; background:#ffffff;">'
        '<div class="todo-open"></div>'
        '<div style="display:flex; gap:8px; margin-top:12px;">'
        '<input type="text" class="todo-input" maxlength="300" placeholder="Add a to-do…"'
        ' style="flex:1 1 auto; font-size:14px; padding:6px 10px;'
        ' border:1px solid #d1d5db; border-radius:6px;">'
        '<button type="button" class="todo-add"'
        ' style="font-size:14px; padding:6px 14px; border:1px solid #d1d5db;'
        ' border-radius:6px; background:#f9fafb; cursor:pointer;">Add</button>'
        '</div>'
        '<div class="todo-done-wrap"></div>'
        '</div>'
        '</div>'
        + TODOS_JS
    )


DISMISS_BANNER_HTML = (
    '<p id="dismiss-counter" style="font-size:13px; color:#4b5563;'
    ' margin:8px 0 24px 0; display:none;">'
    '<span id="dismiss-n">0</span> dismissed today.'
    ' <a href="#" id="show-all"'
    ' style="color:#2563eb; font-weight:500; margin-left:8px;">'
    'Show all</a></p>'
)

INTERACTIVE_JS = """
<script>
(function() {
  const STORAGE_KEY = "dailyBriefDismissed";
  const SECTION_STORAGE_KEY = "dailyBriefSectionsDismissed";
  const LONG_DISMISS_KEY = "dailyBriefLongDismissed";
  const DAY_MS = 24 * 60 * 60 * 1000;
  const today = new Date().toISOString().slice(0, 10);

  function readAll() {
    try { return JSON.parse(localStorage.getItem(STORAGE_KEY) || "{}"); }
    catch (e) { return {}; }
  }
  function writeAll(obj) {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(obj));
  }
  function getToday() {
    const all = readAll();
    return all[today] || [];
  }
  function setToday(list) {
    const fresh = {};
    if (list.length) fresh[today] = list;
    writeAll(fresh);
  }
  function readLong() {
    try { return JSON.parse(localStorage.getItem(LONG_DISMISS_KEY) || "{}"); }
    catch (e) { return {}; }
  }
  function writeLong(obj) {
    localStorage.setItem(LONG_DISMISS_KEY, JSON.stringify(obj));
  }
  function getLongDismissed() {
    const obj = readLong();
    const now = Date.now();
    let changed = false;
    for (const k of Object.keys(obj)) {
      if (!obj[k] || obj[k] < now) { delete obj[k]; changed = true; }
    }
    if (changed) writeLong(obj);
    return obj;
  }
  function addLongDismissed(key, days) {
    const obj = readLong();
    obj[key] = Date.now() + days * DAY_MS;
    writeLong(obj);
  }
  function removeLongDismissed(key) {
    const obj = readLong();
    delete obj[key];
    writeLong(obj);
  }
  function readAllSections() {
    try { return JSON.parse(localStorage.getItem(SECTION_STORAGE_KEY) || "{}"); }
    catch (e) { return {}; }
  }
  function writeAllSections(obj) {
    localStorage.setItem(SECTION_STORAGE_KEY, JSON.stringify(obj));
  }
  function getTodaySections() {
    return readAllSections()[today] || [];
  }
  function setTodaySections(list) {
    const fresh = {};
    if (list.length) fresh[today] = list;
    writeAllSections(fresh);
  }
  function applyDismissedSections() {
    const list = new Set(getTodaySections());
    document.querySelectorAll("[data-section-key]").forEach(section => {
      const key = section.getAttribute("data-section-key");
      if (list.has(key)) section.style.display = "none";
    });
  }
  function updateCounter() {
    const list = getToday();
    const counter = document.getElementById("dismiss-counter");
    const n = document.getElementById("dismiss-n");
    if (!counter || !n) return;
    n.textContent = list.length;
    counter.style.display = list.length ? "block" : "none";
  }
  function applyDismissed() {
    const list = new Set(getToday());
    const longSet = new Set(Object.keys(getLongDismissed()));
    document.querySelectorAll("tr[data-row-key]").forEach(tr => {
      const key = tr.getAttribute("data-row-key");
      if (list.has(key) || longSet.has(key)) {
        tr.style.display = "none";
        const cb = tr.querySelector("input.row-dismiss");
        if (cb) cb.checked = true;
      }
    });
    updateCounter();
  }
  document.addEventListener("DOMContentLoaded", function() {
    applyDismissed();
    applyDismissedSections();
    const refreshBtn = document.getElementById("refresh-btn");
    if (refreshBtn) {
      refreshBtn.addEventListener("click", function() {
        refreshBtn.disabled = true;
        refreshBtn.textContent = "Refreshing…";
        window.location.reload();
      });
      // A tab left open keeps showing the day it was loaded. On return, reload it when it is
      // from an earlier day or over 3 hours old; if something was typed, only flag the button.
      const loadedAt = new Date();
      let typed = false, reloading = false;
      document.addEventListener("input", function(e) {
        if (e.target && e.target.matches("textarea, select, input:not([type=checkbox])")) typed = true;
      }, true);
      const checkStale = function() {
        if (document.visibilityState !== "visible" || reloading) return;
        const now = new Date();
        if (now.toDateString() === loadedAt.toDateString() && now - loadedAt < 3 * 3600 * 1000) return;
        const modal = document.getElementById("daq-invite-modal");
        if (typed || (modal && modal.style.display === "flex")) {
          refreshBtn.textContent = "↻ This page is out of date: refresh";
          refreshBtn.style.color = "#b91c1c";
          refreshBtn.style.borderColor = "#b91c1c";
          return;
        }
        reloading = true;
        refreshBtn.disabled = true;
        refreshBtn.textContent = "Refreshing…";
        window.location.reload();
      };
      document.addEventListener("visibilitychange", checkStale);
      window.addEventListener("focus", checkStale);
      window.addEventListener("pageshow", checkStale);
    }
    document.querySelectorAll(".crm-post").forEach(btn => {
      btn.addEventListener("click", function() {
        const key = btn.getAttribute("data-key");
        const row = document.querySelector('[data-crm-row="' + CSS.escape(key) + '"]');
        const ppsEl = row ? row.querySelector(".crm-pps") : null;
        const serEl = row ? row.querySelector(".crm-series") : null;
        btn.disabled = true;
        btn.textContent = "Posting…";
        fetch(window.location.pathname + window.location.search, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            action: "crm_post",
            key: key,
            pps: ppsEl ? ppsEl.value : "",
            series: serEl ? serEl.value : ""
          })
        }).then(r => r.json()).then(d => {
          if (d && d.ok) {
            btn.textContent = "✓ Posted";
            btn.style.background = "#d1fae5";
            btn.style.borderColor = "#6ee7b7";
            if (row) { row.style.opacity = "0.55"; }
          } else {
            btn.disabled = false;
            btn.textContent = "Retry";
            alert("Post failed: " + ((d && d.error) || "unknown error"));
          }
        }).catch(e => {
          btn.disabled = false;
          btn.textContent = "Retry";
          alert("Post failed: " + e);
        });
      });
    });
    function crmRowAction(btn, action, confirmMsg) {
      const key = btn.getAttribute("data-key");
      if (confirmMsg && !confirm(confirmMsg)) { return; }
      const row = document.querySelector('[data-crm-row="' + CSS.escape(key) + '"]');
      btn.disabled = true;
      fetch(window.location.pathname + window.location.search, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: action, key: key })
      }).then(r => r.json()).then(d => {
        if (d && d.ok) {
          if (row) { row.style.display = "none"; }
        } else {
          btn.disabled = false;
          alert("Failed: " + ((d && d.error) || "unknown error"));
        }
      }).catch(e => {
        btn.disabled = false;
        alert("Failed: " + e);
      });
    }
    document.querySelectorAll(".crm-snooze").forEach(btn => {
      btn.addEventListener("click", function() {
        crmRowAction(btn, "crm_snooze", null);
      });
    });
    document.querySelectorAll(".crm-delete").forEach(btn => {
      btn.addEventListener("click", function() {
        crmRowAction(btn, "crm_delete", "Delete this valuation update permanently?");
      });
    });
    document.querySelectorAll(".section-hide").forEach(btn => {
      btn.addEventListener("click", function() {
        const section = btn.closest("[data-section-key]");
        if (!section) return;
        const key = section.getAttribute("data-section-key");
        const list = getTodaySections();
        if (!list.includes(key)) list.push(key);
        setTodaySections(list);
        section.style.display = "none";
      });
    });
    document.querySelectorAll(".daily-action-link").forEach(link => {
      link.addEventListener("click", function() {
        const section = link.closest("[data-section-key]");
        if (!section) return;
        const key = section.getAttribute("data-section-key");
        const list = getTodaySections();
        if (!list.includes(key)) list.push(key);
        setTodaySections(list);
        section.style.display = "none";
      });
    });
    document.querySelectorAll("select.row-snooze").forEach(sel => {
      sel.addEventListener("change", function() {
        const key = this.getAttribute("data-row-key");
        const tr = this.closest("tr[data-row-key]");
        const v = this.value;
        if (!v) {
          removeLongDismissed(key);
          if (tr) tr.style.display = "";
          return;
        }
        const days = parseInt(v, 10) || 1;
        addLongDismissed(key, days);
        if (tr) tr.style.display = "none";
      });
    });
    function reportDone(el, key, done) {
      const ownerEl = el.closest("[data-owner]");
      const owner = ownerEl ? ownerEl.getAttribute("data-owner") : "chad";
      fetch(window.location.pathname + window.location.search, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ action: "row_done", key: key, owner: owner, done: done })
      }).catch(() => {});
    }
    document.querySelectorAll("button.lead-email-update").forEach(btn => {
      btn.addEventListener("click", function() {
        const key = btn.getAttribute("data-row-key");
        const tr = btn.closest("tr[data-row-key]");
        const input = tr ? tr.querySelector("input.lead-email") : null;
        const email = input ? input.value.trim() : "";
        const pid = input ? input.getAttribute("data-person-id") : "";
        if (!email) { alert("Enter the new work email first."); return; }
        btn.disabled = true;
        fetch(window.location.pathname + window.location.search, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ action: "lead_email", person_id: pid, email: email })
        }).then(r => r.json()).then(d => {
          if (d && d.ok) {
            const list = getToday();
            if (!list.includes(key)) list.push(key);
            setToday(list);
            if (tr) tr.style.display = "none";
            updateCounter();
          } else {
            btn.disabled = false;
            alert("Failed: " + ((d && d.error) || "unknown error"));
          }
        }).catch(e => { btn.disabled = false; alert("Failed: " + e); });
      });
    });
    document.querySelectorAll("input.row-dismiss").forEach(cb => {
      cb.addEventListener("change", function() {
        const key = this.getAttribute("data-row-key");
        const daysAttr = this.getAttribute("data-dismiss-days");
        const tr = this.closest("tr[data-row-key]");
        reportDone(this, key, this.checked);
        if (daysAttr !== null) {
          if (this.checked) {
            const days = parseInt(daysAttr, 10) || 30;
            addLongDismissed(key, days);
            if (tr) tr.style.display = "none";
          } else {
            removeLongDismissed(key);
            if (tr) tr.style.display = "";
          }
          return;
        }
        const list = getToday();
        if (this.checked) {
          if (!list.includes(key)) list.push(key);
          if (tr) tr.style.display = "none";
        } else {
          const idx = list.indexOf(key);
          if (idx >= 0) list.splice(idx, 1);
          if (tr) tr.style.display = "";
        }
        setToday(list);
        updateCounter();
      });
    });
    const showAll = document.getElementById("show-all");
    if (showAll) {
      showAll.addEventListener("click", function(e) {
        e.preventDefault();
        setToday([]);
        setTodaySections([]);
        writeLong({});
        document.querySelectorAll("tr[data-row-key]").forEach(tr => {
          tr.style.display = "";
          const cb = tr.querySelector("input.row-dismiss");
          if (cb) cb.checked = false;
        });
        document.querySelectorAll("[data-section-key]").forEach(section => {
          section.style.display = "";
        });
        updateCounter();
      });
    }

    const filterButtons = document.querySelectorAll("[data-filter-btn]");
    const queues = document.querySelectorAll("[data-owner]");
    function applyFilter(owner) {
      queues.forEach(q => {
        q.style.display = (!owner || q.getAttribute("data-owner") === owner)
          ? "" : "none";
      });
      filterButtons.forEach(b => {
        b.classList.toggle("active", b.getAttribute("data-filter-btn") === owner);
      });
    }
    filterButtons.forEach(btn => {
      btn.addEventListener("click", function() {
        const target = btn.getAttribute("data-filter-btn");
        const isActive = btn.classList.contains("active");
        applyFilter(isActive ? null : target);
      });
    });

    document.querySelectorAll(".activity-entry").forEach(entry => {
      const snippet = entry.querySelector(".activity-snippet");
      const full = entry.querySelector(".activity-full");
      if (!snippet || !full) return;
      const snippetText = snippet.textContent.replace(/\\.\\.\\.$/, "").trim();
      const fullText = full.textContent.trim();
      if (snippetText === fullText) return;
      entry.style.cursor = "pointer";
      entry.addEventListener("click", function(e) {
        e.stopPropagation();
        const expanded = entry.dataset.expanded === "true";
        snippet.style.display = expanded ? "" : "none";
        full.style.display = expanded ? "none" : "";
        entry.dataset.expanded = expanded ? "false" : "true";
      });
    });
  });
})();
</script>
"""


def _render_html(crossed, tight, to_close, to_invoice, leads,
                 newsletter_recipient_count, leads_to_revive_count, date_str,
                 companies_by_id, priority_leads, to_post,
                 spv_managers_to_warm, top_buyers_to_warm,
                 popular_spv_managers, priority_names, interactive=False,
                 leads_history_ok=True):
    pu_pending, pu_awaiting = _build_crm_updates(interactive)
    chad_count = (
        len(to_invoice) + len(to_close) + len(crossed) + len(tight)
        + len(spv_managers_to_warm) + len(top_buyers_to_warm)
    )
    kate_count = (len(to_post) + len(leads) + len(priority_names)
                  + len(pu_pending) + len(pu_awaiting))
    out = []
    wa_url = os.environ.get("WA_ADMIN_URL")
    if interactive:
        out.append(
            "<!doctype html>"
            '<html lang="en"><head>'
            '<meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1">'
            '<base target="_blank">'
            '<title>Daily Brief · GG Admin</title>'
            '<link rel="icon" href="data:image/svg+xml,<svg xmlns=%22http://www.w3.org/2000/svg%22 viewBox=%220 0 100 100%22><text y=%22.9em%22 font-size=%2290%22>☀️</text></svg>">'
            f'<link rel="stylesheet" href="{escape(MASTER_CSS_URL, quote=True)}">'
            '</head><body class="reset-anchor">'
            f'<div style="background:#ffffff; {CONTAINER_STYLE}">'
            f'<h1 class="page-title">Daily Brief — {escape(date_str)}</h1>'
            '<div class="filter-bar">'
            '<button type="button" id="refresh-btn" class="refresh-btn">'
            '↻ Refresh data</button>'
            '<button type="button" class="filter-btn"'
            f' data-filter-btn="chad">Chad: {chad_count}'
            f" To Do{'' if chad_count == 1 else 's'}</button>"
            '<button type="button" class="filter-btn"'
            f' data-filter-btn="kate">Kate: {kate_count}'
            f" To Do{'' if kate_count == 1 else 's'}</button>"
            '</div>'
        )
        out.append(DISMISS_BANNER_HTML)
    else:
        out.append(
            "<html><body style=\"" + BODY_STYLE + "\">"
            f'<div style="{CONTAINER_STYLE}">'
            f'<h1 style="{H1_STYLE}">Daily Brief — {escape(date_str)}</h1>'
        )
        web_base = os.environ.get("BRIEF_PAGE_URL")
        web_key = os.environ.get("BRIEF_PAGE_KEY")
        if web_base and web_key:
            sep = "&" if "?" in web_base else "?"
            web_url = f"{web_base}{sep}key={quote(web_key, safe='')}"
            out.append(
                f'<p style="font-family:{FONT_STACK}; font-size:14px; margin:0 0 24px 0;">'
                f'<a href="{escape(web_url, quote=True)}" '
                'style="color:#2563eb; text-decoration:none; font-weight:500;">'
                'Open the interactive Daily Brief &rarr;</a></p>'
            )
            out.append(
                '<p style="font-size:14px; margin:0 0 24px 0;">'
                f'<a href="{escape(web_url, quote=True)}"'
                f' style="{LINK_STYLE_500}">'
                'View interactive web version &rarr;</a></p>'
            )

    # ── Deal access queue (website only; hidden when empty) ──────────────
    if interactive:
        out.append(_render_access_queue_section())

    # ── To-dos (website only) ─────────────────────────────────────────────
    if interactive:
        out.append(_render_todos_box())

    # ── Daily actions (website only) ──────────────────────────────────────
    if interactive:
        out.append('<div data-owner="chad">')
        out.append(f'<h1 style="{QUEUE_H1_STYLE_TOP}">Daily actions</h1>')
        out.append(
            '<div data-section-key="chad-0-pricing" '
            'style="border:1px solid #e5e7eb; border-radius:8px; '
            'padding:16px 18px; margin:0 0 12px 0; background:#ffffff;">'
            '<a href="https://jw2kk4a73jbft32yf5lr7u22bm0bgkiy.lambda-url.us-east-1.on.aws/" '
            'target="_blank" rel="noopener" class="daily-action-link" '
            'style="color:#2563eb; text-decoration:none; font-size:16px; font-weight:600;">'
            'Update third-party pricing &rarr;</a>'
            '<div style="font-size:13px; color:#6b7280; margin-top:4px;">'
            'Opens the Hiive pricing tool. This item returns tomorrow.</div>'
            '</div>'
        )
        out.append(
            '<div data-section-key="chad-0-admin" '
            'style="border:1px solid #e5e7eb; border-radius:8px; '
            'padding:16px 18px; margin:0 0 12px 0; background:#ffffff;">'
            '<a href="https://jtm2stbnfelfoabi3yvyvyqovu0wxahu.lambda-url.us-east-1.on.aws/'
            '?view=admin" '
            'target="_blank" rel="noopener" class="daily-action-link" '
            'style="color:#2563eb; text-decoration:none; font-size:16px; font-weight:600;">'
            'Admin portal &rarr;</a>'
            '</div>'
        )
        if wa_url:
            out.append(
                '<div data-section-key="chad-0-whatsapp" '
                'style="border:1px solid #e5e7eb; border-radius:8px; '
                'padding:16px 18px; margin:0 0 12px 0; background:#ffffff;">'
                f'<a href="{escape(wa_url, quote=True)}" '
                'target="_blank" rel="noopener" class="daily-action-link" '
                'style="color:#2563eb; text-decoration:none; font-size:16px; font-weight:600;">'
                'Send WhatsApp messages &rarr;</a>'
                '<div style="font-size:13px; color:#6b7280; margin-top:4px;">'
                "Review today's captured client WhatsApp messages and send them to the "
                'compliance archive.</div>'
                '</div>'
            )
        out.append('</div>')

    # ── Chad — Trading queue ──────────────────────────────────────────────
    out.append('<div data-owner="chad">')
    if interactive:
        out.append('<h1>Chad — Trading queue</h1>')
    else:
        out.append(
            f'<h1 style="{QUEUE_H1_STYLE}">Chad — Trading queue</h1>'
        )

    # ── A. INVOICE ────────────────────────────────────────────────────────
    out.append(_section_open(
        "chad-1-invoice", "1. INVOICE: Get paid and win deal", interactive,
    ))
    if not to_invoice:
        out.append(_muted_p("(No SPA-signed deals awaiting invoice.)",
                            interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Deal Title", "Contact", "IQF", "CEF", "Agent Agreement",
        ], with_checkbox=interactive, interactive=interactive))
        for r in to_invoice:
            co = companies_by_id.get(_normalize_id(_company_id(r["deal"])))
            contact_html, iqf_html, cef_html = _people_cells(
                r["people"], deal=r["deal"], company=co, interactive=interactive,
            )
            did = r["deal"].get("id")
            out.append(
                _row_open("A", did, interactive)
                + _checkbox_td("A", did, interactive)
                + _td(_deal_title_link(r["deal"], interactive=interactive),
                      interactive=interactive)
                + _td(contact_html, interactive=interactive)
                + _td(iqf_html, interactive=interactive)
                + _td(cef_html, interactive=interactive)
                + _td(_commission_cell(r["deal"]), interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    # ── B. CLOSE ──────────────────────────────────────────────────────────
    out.append(_section_open(
        "chad-2-close", "2. CLOSE: Move toward finish line", interactive,
    ))
    if not to_close:
        out.append(_muted_p("(Nothing to close.)", interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Stage", "Deal Title", ("Buyer", "Seller"),
            "IQF", "CEF", "Agent Agreement", "Latest activity",
        ], with_checkbox=interactive, interactive=interactive))
        for r in to_close:
            co = companies_by_id.get(_normalize_id(_company_id(r["deal"])))
            buyer, seller = _split_contacts_by_role(r["people"], r["deal"])
            contact_html = _stacked_contact_cell(buyer, seller, r["deal"], co,
                                                 interactive=interactive)
            iqf_html = _stacked_iqf_cell(buyer, seller, r["deal"])
            cef_html = _stacked_cef_cell(buyer, seller)
            agreement_html = _stacked_agreement_cell(r["deal"], buyer, seller)
            did = r["deal"].get("id")
            out.append(
                _row_open("B", did, interactive)
                + _checkbox_td("B", did, interactive)
                + _td(escape(r["stage"]), interactive=interactive)
                + _td(_deal_title_link(r["deal"], interactive=interactive),
                      interactive=interactive)
                + _td(contact_html, interactive=interactive)
                + _td(iqf_html, interactive=interactive)
                + _td(cef_html, interactive=interactive)
                + _td(agreement_html, interactive=interactive)
                + _td(_latest_activity_cell(r.get("latest_notes") or []),
                      interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    # ── C. INTRODUCE ──────────────────────────────────────────────────────
    out.append(_section_open(
        "chad-3-introduce", "3. INTRODUCE: Crossed trades", interactive,
    ))
    if not crossed:
        out.append(_muted_p("(None)", interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Company", "Structure",
            "Buy", "Buy Deal ID",
            "Sell", "Sell Deal ID",
            ("Buyer", "Seller"),
            "% Diff",
        ], with_checkbox=interactive, interactive=interactive))
        for r in crossed:
            b_pc = r["buy_primary"]
            s_pc = r["sell_primary"]
            buy_co = companies_by_id.get(_normalize_id(_company_id(r["buy_deal"])))
            sell_co = companies_by_id.get(_normalize_id(_company_id(r["sell_deal"])))
            buyer_html = _single_contact_cell(b_pc, r["buy_deal"], buy_co,
                                              interactive=interactive)
            seller_html = _single_contact_cell(s_pc, r["sell_deal"], sell_co,
                                               interactive=interactive)
            contact_html = _stack2(buyer_html, seller_html)
            buy_id = r["buy_deal"].get("id")
            sell_id = r["sell_deal"].get("id")
            row_id = f"{buy_id}_{sell_id}" if buy_id and sell_id else (buy_id or sell_id)
            out.append(
                _row_open("C", row_id, interactive)
                + _checkbox_td("C", row_id, interactive)
                + _td(escape(r["company"]), interactive=interactive)
                + _td(escape(r["structure"]), interactive=interactive)
                + _td(escape(_fmt_price(r["buy_price"])), interactive=interactive)
                + _td(_deal_link(r["buy_deal"], interactive=interactive),
                      interactive=interactive)
                + _td(escape(_fmt_price(r["sell_price"])), interactive=interactive)
                + _td(_deal_link(r["sell_deal"], interactive=interactive),
                      interactive=interactive)
                + _td(contact_html, interactive=interactive)
                + _td(f"{r['pct']:+.2f}%", interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    # ── D. EXPLORE ────────────────────────────────────────────────────────
    out.append(_section_open(
        "chad-4-explore",
        "4. EXPLORE: Update or engage close matches",
        interactive,
    ))
    if not tight:
        out.append(_muted_p("(None)", interactive=interactive))
    else:
        groups = [
            ("BUY", "BUY trades close to ask",
             [r for r in tight if r["side"] == "BUY"]),
            ("SELL", "SELL trades close to bid",
             [r for r in tight if r["side"] == "SELL"]),
        ]
        rendered_any = False
        for side_key, sub_heading, group in groups:
            if not group:
                continue
            if rendered_any:
                out.append(SECTION_GAP_HTML)
            rendered_any = True
            if interactive:
                out.append(f'<p>{escape(sub_heading)}</p>')
            else:
                out.append(
                    f'<p style="{SUB_HEADING_STYLE}">{escape(sub_heading)}</p>'
                )
            if side_key == "BUY":
                labels = [
                    "Deal Title", "Stage", "Structure",
                    "Your Bid", "Market Ask", "% Diff",
                    "Contact", "IQF", "CEF",
                ]
            else:
                labels = [
                    "Deal Title", "Stage", "Structure",
                    "Your Offer", "Market Bid", "% Diff",
                    "Contact", "IQF", "CEF",
                ]
            out.append(_open_table(interactive=interactive))
            out.append(_header_row(labels, with_checkbox=interactive,
                                   interactive=interactive))
            for r in group:
                pc = r["primary"]
                n, e = _person_name_email(pc)
                iqf_html = _iqf_cell(pc, r["deal"])
                cef_html = _cef_cell(pc, r["deal"])
                co = companies_by_id.get(_normalize_id(_company_id(r["deal"])))
                contact_html = _contact_cell(n, email=e, person_id=pc.get("id"),
                                              interactive=interactive)
                env = _envelope_link(r["deal"], pc, co, interactive=interactive)
                if env:
                    contact_html = f"{contact_html}{env}"
                contact_html = f"{contact_html}{_nudge_link(r['deal'].get('id'), interactive=interactive)}"
                dist_extra = (
                    f" background-color:{NEG_DISTANCE_BG};"
                    if r["distance"] is not None and r["distance"] < 0 else ""
                )
                dist_cell = (
                    "&mdash;" if r["distance"] is None
                    else f"{r['distance'] * 100:+.2f}%"
                )
                if r.get("big_bid"):
                    dist_cell = f"{dist_cell} ($1M+)"
                did = r["deal"].get("id")
                out.append(
                    _row_open("D", did, interactive)
                    + _checkbox_td("D", did, interactive)
                    + _td(_deal_title_link(r["deal"], interactive=interactive),
                          interactive=interactive)
                    + _td(escape(r["stage"]), interactive=interactive)
                    + _td(escape(r["structure"]), interactive=interactive)
                    + _td(escape(_fmt_price(r["your_price"])),
                          interactive=interactive)
                    + _td(escape(_fmt_price(r["marketplace_price"])),
                          interactive=interactive)
                    + _td(dist_cell, extra=dist_extra,
                          interactive=interactive)
                    + _td(contact_html, interactive=interactive)
                    + _td(iqf_html, interactive=interactive)
                    + _td(cef_html, interactive=interactive)
                    + "</tr>"
                )
            out.append("</table>")
    out.append(_section_close())

    # ── 5. TOP BUYERS TO WARM ─────────────────────────────────────────────
    out.append(_section_open(
        "chad-5-top-buyers", "5. TOP BUYERS TO WARM", interactive,
    ))
    out.append(_muted_p(f"{len(top_buyers_to_warm)} top buyers to warm",
                        interactive=interactive))
    if not top_buyers_to_warm:
        out.append(_muted_p("(None)", interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row(
            ["Name", "Email", "Type", "Max Ticket", "# Buy Interests", "IQF"],
            with_checkbox=interactive, interactive=interactive,
        ))
        for r in top_buyers_to_warm:
            pid = r["person_id"]
            name_cell = _contact_cell(
                r["name"], email=r["email"], person_id=pid,
                interactive=interactive,
            )
            try:
                won_total = float(r.get("won_deals_total") or 0)
            except (TypeError, ValueError):
                won_total = 0.0
            if won_total > 0:
                title = f"Won deals: ${int(won_total):,}"
                name_cell = (
                    f'{name_cell} '
                    f'<span title="{escape(title, quote=True)}"'
                    ' style="color:#16a34a; font-weight:600;">$</span>'
                )
            out.append(
                _row_open("H", pid, interactive)
                + _checkbox_td("H", pid, interactive, dismiss_days=30)
                + _td(name_cell, interactive=interactive)
                + _td(_email_link(r["email"], interactive=interactive),
                      interactive=interactive)
                + _td(escape(r["transactor_type"]),
                      interactive=interactive)
                + _td(escape(r["max_ticket"]), interactive=interactive)
                + _td(f"{r['buy_count']}", interactive=interactive)
                + _td(_colorize_symbol(r["iqf"]), interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    # ── 6. SPV MANAGERS TO WARM ───────────────────────────────────────────
    out.append(_section_open(
        "chad-6-spv-managers", "6. SPV MANAGERS TO WARM", interactive,
    ))
    out.append(_muted_p(f"{len(spv_managers_to_warm)} SPV managers to warm",
                        interactive=interactive))
    if not spv_managers_to_warm:
        out.append(_muted_p("(None)", interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Name", "Email", "Top SPV Manager", "# Sells", "# Buys", "CEF",
        ], with_checkbox=interactive, interactive=interactive))
        for r in spv_managers_to_warm:
            pid = r["person_id"]
            out.append(
                _row_open("G", pid, interactive)
                + _checkbox_td("G", pid, interactive, dismiss_days=30)
                + _td(_contact_cell(
                    r["name"], email=r["email"], person_id=pid,
                    interactive=interactive,
                ), interactive=interactive)
                + _td(_email_link(r["email"], interactive=interactive),
                      interactive=interactive)
                + _td(escape(r["spv_value"]), interactive=interactive)
                + _td(f"{r['sell_count']}", interactive=interactive)
                + _td(f"{r['buy_count']}", interactive=interactive)
                + _td(_colorize_symbol(r["cef"]), interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    out.append("</div>")  # close data-owner="chad"

    # ── Kate — Queue ──────────────────────────────────────────────────────
    out.append('<div data-owner="kate">')
    if interactive:
        out.append('<h1>Kate — Queue</h1>')
    else:
        out.append(
            f'<h1 style="{QUEUE_H1_STYLE_TOP}">Kate — Queue</h1>'
        )

    # ── 0. UPDATE CRM ────────────────────────────────────────────────────
    out.append(_section_open(
        "kate-0-crm-updates", "0. UPDATE CRM: New valuations from the news",
        interactive,
    ))
    if not pu_pending and not pu_awaiting:
        out.append(_muted_p("(No pending valuation updates.)",
                            interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row(
            ["Company", "Headline", "Date", "New LR Val", "New LR PPS",
             "Series", ""],
            with_checkbox=False, interactive=interactive))
        if pu_pending:
            for r in pu_pending:
                c = r["_calc"]
                val_s = f"${c['new_val_bn']:.2f}B" if c["new_val_bn"] else "&mdash;"
                if c["cur_val"]:
                    val_s += ('<div style="font-size:11px; color:#9ca3af;">'
                              f"now ${c['cur_val']:.2f}B</div>")
                cur_pps_note = ""
                if c["cur_pps"]:
                    cur_pps_note = ('<div style="font-size:11px; color:#9ca3af;">'
                                    f"now ${c['cur_pps']:.2f}</div>")
                head = escape(r.get("headline") or "")
                url = escape(r.get("url") or "", quote=True)
                head_html = f'<a href="{url}">{head}</a>' if url else head
                co_id = r.get("co_id")
                co_name = escape(r.get("company") or "")
                if co_id:
                    co_html = (f'<a href="https://app.pipelinedeals.com/companies/'
                               f'{escape(str(co_id), quote=True)}">{co_name}</a>')
                else:
                    co_html = co_name
                rkey = escape(r.get("_key") or "", quote=True)
                if interactive:
                    pps_val = f"{c['new_pps']:.2f}" if c["new_pps"] else ""
                    pps_note = ""
                    if c["pps_source"] == "derived":
                        pps_note = ('<div style="font-size:11px; color:#9ca3af;">'
                                    'estimated</div>')
                    pps_cell = (
                        f'<input type="text" class="crm-pps" data-key="{rkey}"'
                        f' value="{pps_val}" placeholder="look up"'
                        ' style="width:82px; padding:3px 5px; font-family:inherit;'
                        ' font-size:13px;">' + pps_note + cur_pps_note
                    )
                    series_cell = (
                        f'<input type="text" class="crm-series" data-key="{rkey}"'
                        f' value="{escape(r.get("round_series") or "", quote=True)}"'
                        ' placeholder="e.g. Series D"'
                        ' style="width:92px; padding:3px 5px; font-family:inherit;'
                        ' font-size:13px;">'
                    )
                    post_cell = (
                        f'<button type="button" class="crm-post" data-key="{rkey}"'
                        ' style="padding:5px 14px; border-radius:999px; cursor:pointer;'
                        ' border:1px solid #b8c2cc; background:#CCDBEA;'
                        ' font-family:inherit; font-size:13px; font-weight:500;">'
                        'Post</button>'
                        f'<div style="margin-top:6px;">'
                        f'<button type="button" class="crm-snooze" data-key="{rkey}"'
                        ' style="padding:3px 8px; border-radius:999px; cursor:pointer;'
                        ' border:1px solid #d1d5db; background:#f3f4f6;'
                        ' font-family:inherit; font-size:11px; margin-right:4px;">'
                        'Snooze 1w</button>'
                        f'<button type="button" class="crm-delete" data-key="{rkey}"'
                        ' style="padding:3px 8px; border-radius:999px; cursor:pointer;'
                        ' border:1px solid #d1d5db; background:#f3f4f6;'
                        ' font-family:inherit; font-size:11px; color:#b91c1c;">'
                        'Delete</button></div>'
                    )
                else:
                    if c["new_pps"]:
                        tag = " (est.)" if c["pps_source"] == "derived" else ""
                        pps_cell = f"${c['new_pps']:.2f}{tag}"
                    else:
                        pps_cell = "&mdash; needs lookup"
                    pps_cell += cur_pps_note
                    series_cell = escape(r.get("round_series") or "") or "&mdash;"
                    post_cell = ""
                out.append(
                    f'<tr data-crm-row="{rkey}">'
                    + _td(co_html, interactive=interactive)
                    + _td(head_html, interactive=interactive)
                    + _td(escape(r.get("date") or ""), interactive=interactive)
                    + _td(val_s, interactive=interactive)
                    + _td(pps_cell, interactive=interactive)
                    + _td(series_cell, interactive=interactive)
                    + _td(post_cell, interactive=interactive)
                    + "</tr>"
                )
        if pu_awaiting:
            for r in pu_awaiting:
                url = escape(r.get("url") or "", quote=True)
                head = escape(r.get("headline") or "")
                head_html = f'<a href="{url}">{head}</a>' if url else head
                co_id = r.get("co_id")
                co_name = escape(r.get("company") or "")
                if co_id:
                    co_html = (f'<a href="https://app.pipelinedeals.com/companies/'
                               f'{escape(str(co_id), quote=True)}">{co_name}</a>')
                else:
                    co_html = co_name
                rkey = escape(r.get("_key") or "", quote=True)
                written_pps = _pu_float(r.get("written_pps"))
                written_val = _pu_float(r.get("written_val_bn"))
                val_s = f"${written_val:.2f}B" if written_val else "&mdash;"
                val_s += ('<div style="font-size:11px; color:#9ca3af;">'
                          'written to CRM</div>')
                date_cell = escape(r.get("date") or "")
                if r.get("written_at"):
                    date_cell += ('<div style="font-size:11px; color:#9ca3af;">'
                                  f'posted {escape(str(r.get("written_at")))}</div>')
                note = ("not published - look up" if r.get("_needs_lookup")
                        else "estimated - confirm")
                if interactive:
                    pps_val = f"{written_pps:.2f}" if written_pps else ""
                    pps_cell = (
                        f'<input type="text" class="crm-pps" data-key="{rkey}"'
                        f' value="{pps_val}" placeholder="look up"'
                        ' style="width:82px; padding:3px 5px; font-family:inherit;'
                        ' font-size:13px;">'
                        f'<div style="font-size:11px; color:#9ca3af;">{note}</div>'
                    )
                    post_cell = (
                        f'<button type="button" class="crm-post" data-key="{rkey}"'
                        ' style="padding:5px 14px; border-radius:999px; cursor:pointer;'
                        ' border:1px solid #b8c2cc; background:#CCDBEA;'
                        ' font-family:inherit; font-size:13px; font-weight:500;">'
                        'Post</button>'
                        f'<div style="margin-top:6px;">'
                        f'<button type="button" class="crm-snooze" data-key="{rkey}"'
                        ' style="padding:3px 8px; border-radius:999px; cursor:pointer;'
                        ' border:1px solid #d1d5db; background:#f3f4f6;'
                        ' font-family:inherit; font-size:11px; margin-right:4px;">'
                        'Snooze 1w</button>'
                        f'<button type="button" class="crm-delete" data-key="{rkey}"'
                        ' style="padding:3px 8px; border-radius:999px; cursor:pointer;'
                        ' border:1px solid #d1d5db; background:#f3f4f6;'
                        ' font-family:inherit; font-size:11px; color:#b91c1c;">'
                        'Delete</button></div>'
                    )
                else:
                    pps_cell = (f"${written_pps:.2f} (est.)" if written_pps
                                else "&mdash; needs lookup")
                    pps_cell += ('<div style="font-size:11px; color:#9ca3af;">'
                                 f'{note}</div>')
                    post_cell = ""
                series_cell = escape(r.get("round_series") or "") or "&mdash;"
                out.append(
                    f'<tr data-crm-row="{rkey}">'
                    + _td(co_html, interactive=interactive)
                    + _td(head_html, interactive=interactive)
                    + _td(date_cell, interactive=interactive)
                    + _td(val_s, interactive=interactive)
                    + _td(pps_cell, interactive=interactive)
                    + _td(series_cell, interactive=interactive)
                    + _td(post_cell, interactive=interactive)
                    + "</tr>"
                )
        out.append("</table>")
    out.append(_section_close())

    # ── E. POST: Trades to post to Notice ─────────────────────────────────
    out.append(_section_open(
        "kate-1-post", "1. POST: Trades to post to Notice", interactive,
    ))
    if not to_post:
        out.append(_muted_p("(Nothing to post — clean book!)",
                            interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Action", "Deal Title", "Volume", "Structure", "Shares", "Price",
        ], with_checkbox=interactive, interactive=interactive))
        for r in to_post:
            d = r["deal"]
            did = d.get("id")
            volume = _cf_number(d, CF_MAX_SIZE)
            shares = _cf_number(d, CF_SHARE_COUNT)
            price = _post_price(d)
            out.append(
                _row_open("E", did, interactive)
                + _checkbox_td("E", did, interactive)
                + _td(escape(r["action"]), interactive=interactive)
                + _td(_deal_title_link(d, interactive=interactive),
                      interactive=interactive)
                + _td(escape(_fmt_price_or_dash(volume)),
                      interactive=interactive)
                + _td(escape(_post_structure_label(d)),
                      interactive=interactive)
                + _td(escape(_fmt_int_or_dash(shares)),
                      interactive=interactive)
                + _td(escape(_fmt_price_or_dash(price)),
                      interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    # ── 2. Priority Names ─────────────────────────────────────────────────
    out.append(_section_open(
        "kate-2-priority-names", "2. Priority Names", interactive,
    ))
    out.append(_muted_p(
        "Companies flagged High Priority (hot Hiive book). Research each for "
        "direct/SPV sellers and enter Pitchbook data.",
        interactive=interactive,
    ))
    if not priority_names:
        out.append(_muted_p(
            "(None flagged — nothing to research today.)",
            interactive=interactive,
        ))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Name", "Action", "# Holders", "Holders",
        ], interactive=interactive))
        for r in priority_names:
            hl = r["holders"]
            if len(hl) > 5:
                holders_text = ", ".join(hl[:5]) + f" + {len(hl) - 5} more"
            else:
                holders_text = ", ".join(hl)
            out.append(
                "<tr>"
                + _td(escape(r["name"]), interactive=interactive)
                + _td("Enter Pitchbook Data", interactive=interactive)
                + _td(escape(str(r["holder_count"])), interactive=interactive)
                + _td(escape(holders_text), interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
    out.append(_section_close())

    # ── 3. Leads to Revive ────────────────────────────────────────────────
    out.append(_section_open(
        "kate-3-leads", "3. Leads to Revive", interactive,
    ))
    out.append(_muted_p(
        f"Priority Leads (active deals, no work email): {len(priority_leads)}",
        interactive=interactive,
    ))
    out.append(_muted_p(
        f"Total Newsletter Recipients: {newsletter_recipient_count}",
        interactive=interactive,
    ))
    out.append(_muted_p(
        f"Leads to Revive: {leads_to_revive_count}",
        interactive=interactive,
    ))

    priority_heading_text = (
        "Priority — active deals with no work email (research these first)"
    )
    if interactive:
        out.append(f'<p>{escape(priority_heading_text)}</p>')
    else:
        priority_heading_style = (
            "font-size:14px; font-weight:600; color:#374151;"
            " margin:16px 0 6px 0;"
        )
        out.append(
            f'<p style="{priority_heading_style}">'
            f'{escape(priority_heading_text)}'
            '</p>'
        )
    if not priority_leads:
        out.append(_muted_p("(No priority leads — clean book!)",
                            interactive=interactive))
    else:
        out.append(_open_table(interactive=interactive))
        out.append(_header_row([
            "Name", "# Active Deals", "Companies", "LinkedIn",
        ], with_checkbox=interactive, interactive=interactive))
        for r in priority_leads:
            name_href = PIPELINE_PERSON_URL.format(
                escape(str(r["person_id"]), quote=True)
            )
            if interactive:
                name_cell = f'<a href="{name_href}">{escape(r["name"])}</a>'
            else:
                name_cell = (
                    f'<a href="{name_href}" style="{LINK_STYLE_500}">'
                    f'{escape(r["name"])}</a>'
                )
            companies = r["companies"]
            if len(companies) > 3:
                companies_text = (
                    ", ".join(companies[:3])
                    + f" + {len(companies) - 3} more"
                )
            else:
                companies_text = ", ".join(companies)
            if r["linked_in_url"]:
                li_href = escape(r["linked_in_url"], quote=True)
                if interactive:
                    li_cell = f'<a href="{li_href}">LinkedIn</a>'
                else:
                    li_cell = (
                        f'<a href="{li_href}" style="{LINK_STYLE_500}">LinkedIn</a>'
                    )
            else:
                li_cell = ""
            pid = r["person_id"]
            out.append(
                _row_open("Fpri", pid, interactive)
                + _email_update_td("Fpri", pid, interactive)
                + _td(name_cell, interactive=interactive)
                + _td(escape(str(r["active_deal_count"])),
                      interactive=interactive)
                + _td(escape(companies_text), interactive=interactive)
                + _td(li_cell, interactive=interactive)
                + "</tr>"
            )
        out.append("</table>")
        out.append(SECTION_GAP_HTML)

    if not leads:
        out.append(_muted_p("(No leads to revive — clean book!)",
                            interactive=interactive))
    else:
        tier_counts = {}
        for r in leads:
            tier_counts[r.get("tier", "D")] = tier_counts.get(r.get("tier", "D"), 0) + 1
        out.append(_muted_p(
            "Ranked by history — "
            + " · ".join(
                f"{LEAD_TIER_LABELS[t]}: {tier_counts.get(t, 0)}"
                for t in ("A", "B", "C", "D")
            )
            + " (Cold is collapsed below)",
            interactive=interactive,
        ))
        if not leads_history_ok:
            out.append(_muted_p(
                "Closed-deal history could not be read — ranking uses live deals only.",
                interactive=interactive,
            ))

        def _lead_row_html(r):
            person_href = PIPELINE_PERSON_URL.format(
                escape(str(r["person_id"]), quote=True)
            )
            if interactive:
                name_cell = f'<a href="{person_href}">{escape(r["name"])}</a>'
            else:
                name_cell = (
                    f'<a href="{person_href}" style="{LINK_STYLE_500}">'
                    f'{escape(r["name"])}</a>'
                )
            if r["linked_in_url"]:
                li_href = escape(r["linked_in_url"], quote=True)
                if interactive:
                    li_cell = f'<a href="{li_href}">LinkedIn</a>'
                else:
                    li_cell = (
                        f'<a href="{li_href}" style="{LINK_STYLE_500}">LinkedIn</a>'
                    )
            else:
                li_cell = ""
            if r["company_website"] and r["company_name"]:
                co_href = escape(r["company_website"], quote=True)
                if interactive:
                    co_cell = f'<a href="{co_href}">{escape(r["company_name"])}</a>'
                else:
                    co_cell = (
                        f'<a href="{co_href}" style="{LINK_STYLE}">'
                        f'{escape(r["company_name"])}</a>'
                    )
            elif r["company_name"]:
                co_cell = escape(r["company_name"])
            else:
                co_cell = ""
            pid = r["person_id"]
            return (
                _row_open("Fmain", pid, interactive)
                + _email_update_td("Fmain", pid, interactive)
                + _td(escape(LEAD_TIER_LABELS.get(r.get("tier"), "")),
                      " white-space:nowrap;", interactive=interactive)
                + _td(name_cell, interactive=interactive)
                + _td(escape(r.get("why", "")), interactive=interactive)
                + _td(escape(r.get("action", "")), interactive=interactive)
                + _td(escape(r["reason"]), interactive=interactive)
                + _td(li_cell, interactive=interactive)
                + _td(co_cell, interactive=interactive)
                + "</tr>"
            )

        lead_headers = ["Tier", "Name", "Why", "Action", "Email", "LinkedIn", "Company"]
        ranked = [r for r in leads if r.get("tier") != "D"]
        cold = [r for r in leads if r.get("tier") == "D"]
        if ranked:
            out.append(_open_table(interactive=interactive))
            out.append(_header_row(lead_headers, with_checkbox=interactive,
                                   interactive=interactive))
            for r in ranked:
                out.append(_lead_row_html(r))
            out.append("</table>")
        else:
            out.append(_muted_p("(No traded, engaged or vetted leads to revive.)",
                                interactive=interactive))
        if cold and interactive:
            out.append(
                '<details style="margin-top:16px;"><summary style="cursor:pointer;'
                ' color:#6b7280;">'
                f'Cold — never vetted, no deals ({len(cold)})</summary>'
            )
            out.append(_open_table(interactive=interactive))
            out.append(_header_row(lead_headers, with_checkbox=interactive,
                                   interactive=interactive))
            for r in cold:
                out.append(_lead_row_html(r))
            out.append("</table></details>")
        elif cold:
            out.append(_muted_p(
                f"Cold — never vetted, no deals: {len(cold)} (shown on the online brief only)",
                interactive=interactive,
            ))
    out.append(_section_close())

    out.append("</div>")  # close data-owner="kate"

    if interactive:
        out.append("</div>")
        out.append(INTERACTIVE_JS)
        out.append("</body></html>")
    else:
        out.append("</div></body></html>")
    return "".join(out)


def _build_brief_html(interactive):
    now = datetime.now(timezone.utc)
    date_str = f"{now:%B} {now.day}, {now.year}"

    s3 = boto3.client("s3", region_name=S3_REGION)
    deals_doc = _fetch_json(s3, "deals.json")
    companies_doc = _fetch_json(s3, "companies.json")
    people_doc = _fetch_json(s3, "people.json")
    security_names = _load_security_names(s3)
    deals = deals_doc.get("deals", []) or []
    companies = companies_doc.get("companies", []) or []
    people = people_doc.get("people", []) or []

    people_by_id = {}
    for p in people:
        nid = _normalize_id(p.get("id"))
        if nid is not None:
            people_by_id[nid] = p
    global _ROLE_PEOPLE_BY_ID, _BRIEF_VIS_MAP
    _ROLE_PEOPLE_BY_ID = people_by_id
    _BRIEF_VIS_MAP = _visibility_map(deals, s3)
    companies_by_id = {}
    for c in companies:
        cid = _normalize_id(c.get("id"))
        if cid is not None:
            companies_by_id[cid] = c

    # Pipeline JWT for Section B's per-row "Latest activity" lookups.
    # Fetched once per brief render; failure (missing IAM permission, S3
    # error, missing key) falls back to None and notes silently become
    # em dashes in the rendered cells.
    try:
        jwt = get_jwt()
    except Exception:
        jwt = None

    crossed = _build_crossed(deals, people_by_id)
    tight = _build_tight(deals, companies, people_by_id)
    to_close = _build_to_close(deals, now, people_by_id, jwt=jwt)
    to_invoice = _build_to_invoice(deals, now, people_by_id)
    to_post = _build_to_post(deals)
    priority_leads = _build_priority_leads_no_email(people, deals)
    priority_pids = {r["person_id"] for r in priority_leads}
    closed_deals = _load_closed_deals(s3)
    leads = _build_leads_to_revive(people, companies, priority_pids,
                                   deals=deals, closed_deals=closed_deals)
    leads_to_revive_count = len(leads)
    newsletter_recipient_count = _count_newsletter_recipients(people)
    spv_managers_to_warm = _build_spv_managers_to_warm(people)
    top_buyers_to_warm = _build_top_buyers_to_warm(people, jwt=jwt)
    popular_spv_managers = _build_popular_spv_managers(people, security_names)
    priority_names = _build_priority_names(companies, people, security_names)

    body_html = _render_html(
        crossed, tight, to_close, to_invoice, leads,
        newsletter_recipient_count, leads_to_revive_count, date_str,
        companies_by_id, priority_leads, to_post,
        spv_managers_to_warm, top_buyers_to_warm, popular_spv_managers,
        priority_names,
        interactive=interactive,
        leads_history_ok=closed_deals is not None,
    )

    counts = {
        "crossed": len(crossed),
        "tight": len(tight),
        "to_close": len(to_close),
        "to_invoice": len(to_invoice),
        "to_post": len(to_post),
        "leads_to_revive": leads_to_revive_count,
        "priority_leads_no_email": len(priority_leads),
        "newsletter_recipients": newsletter_recipient_count,
        "spv_managers_to_warm": len(spv_managers_to_warm),
        "top_buyers_to_warm": len(top_buyers_to_warm),
        "popular_spv_managers": len(popular_spv_managers),
        "deals": len(deals),
        "companies": len(companies),
        "people": len(people),
    }
    return body_html, date_str, counts


MAILER_SEARCH_ID = 19530439
MAILER_MAX_PAGES = 25
MAILER_BLOCK_DOMAINS = {"rainmakersecurities.com", "rainmakerapac.com"}
MAILER_BLOCK_EMAILS = {
    "cvq@sternventures.com", "christian@belucaventures.com", "ch@acceleratesportsbusiness.com",
    "daniel@kellscapital.com", "gselz@outsetpartners.com", "gcapello@premieralts.com",
    "isubel@marulacap.com", "jack@hamiagroup.com", "js@acceleratesportsbusiness.com",
    "kgilboy@outsetpartners.com", "lh@lab-137.com", "mcaccavo@bomboraadvisory.com",
    "marko@catalytic-life.com", "beards@internetsec.com", "michael@ballardcap.com",
    "pstriebel@outsetpartners.com", "sean@alphalavin.com", "staylor@spry.vc",
    "tbarnes@axisgroupventures.com", "tom@impacts.capital", "wplatt@marulacap.com",
    "yoram@pacificoakscapital.com",
}


def _mailer_blocked(emails):
    """True if any of a recipient's addresses is on the bulk-send blocklist.
    Blank or malformed values are ignored."""
    for e in emails or ():
        if not isinstance(e, str):
            continue
        e = e.strip().lower()
        if e.count("@") != 1:
            continue
        if e in MAILER_BLOCK_EMAILS:
            return True
        domain = e.split("@", 1)[1]
        if not domain:
            continue
        for bd in MAILER_BLOCK_DOMAINS:
            if domain == bd or domain.endswith("." + bd):
                return True
    return False


def _mailer_row_emails(row):
    """Send-to address plus any other email columns carried on a mailer row."""
    return [row[1]] + list(row[3] if len(row) > 3 else ())


def _split_blocked(rows):
    """(sendable_rows, blocked_rows) for bulk mailer recipient rows."""
    keep, blocked = [], []
    for r in rows:
        (blocked if _mailer_blocked(_mailer_row_emails(r)) else keep).append(r)
    return keep, blocked


_MAILER_JWT_CACHE = {"jwt": None, "ts": 0.0}
_MAILER_JWT_LOCK = threading.Lock()
_MAILER_JWT_TTL = 600  # seconds; per warm container


def _mailer_jwt():
    """Pipeline JWT from get_jwt(), cached per container for 10 minutes."""
    with _MAILER_JWT_LOCK:
        now = time.time()
        if (_MAILER_JWT_CACHE["jwt"]
                and now - _MAILER_JWT_CACHE["ts"] < _MAILER_JWT_TTL):
            return _MAILER_JWT_CACHE["jwt"]
        jwt = get_jwt()
        _MAILER_JWT_CACHE.update(jwt=jwt, ts=now)
        return jwt


def _fetch_mailer_page(page, search_id=MAILER_SEARCH_ID):
    url = (
        "https://api.pipelinecrm.com/api/v3/searches/"
        + str(search_id)
        + "/perform.json?per_page=200&page=" + str(page)
    )
    req = urllib.request.Request(url, headers={
        "Accept": "application/json",
        "Authorization": f"Bearer {_mailer_jwt()}",
    })
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode())


def _collect_mailer_entries(data, seen, rows, missing):
    cols = [c.get("id") for c in (data.get("columns") or [])]
    if ("person_first_name" not in cols or "person_email" not in cols
            or "id" not in cols):
        raise RuntimeError(
            "Focused list columns changed; got: "
            + ", ".join(str(c) for c in cols)
        )
    i_first = cols.index("person_first_name")
    i_email = cols.index("person_email")
    i_pid = cols.index("id")  # "id" = Person ID primary-key column
    i_alts = [i for i, c in enumerate(cols)
              if i != i_email and "email" in str(c or "").lower()]
    for entry in (data.get("entries") or []):
        if not isinstance(entry, list) or len(entry) <= max(i_first, i_email, i_pid):
            continue
        first = (entry[i_first] or "").strip()
        email = (entry[i_email] or "").strip()
        if not email:
            continue
        dedupe_key = email.lower()
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        if not first:
            missing.append(email)
        alts = tuple(entry[i] for i in i_alts
                     if i < len(entry) and isinstance(entry[i], str) and entry[i].strip())
        rows.append((first, email, entry[i_pid], alts))


def _fetch_mailer_rows(search_id=MAILER_SEARCH_ID):
    """Run the 'S: Weekly Mailer Leads' focused list (saved search 19530439).
    Page 1 is fetched first to learn the page count; pages 2..N are then
    fetched concurrently. Returns (rows, missing) where rows is
    [(first_name, email)] deduped on lowercased email."""
    seen = set()
    rows = []
    missing = []

    first_page = _fetch_mailer_page(1, search_id)
    _collect_mailer_entries(first_page, seen, rows, missing)

    pagination = first_page.get("pagination") or {}
    try:
        pages = int(pagination.get("pages") or 1)
    except (TypeError, ValueError):
        pages = 1
    pages = min(pages, MAILER_MAX_PAGES)

    if pages > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            futures = {
                pool.submit(_fetch_mailer_page, p, search_id): p
                for p in range(2, pages + 1)
            }
            results = []
            for future in concurrent.futures.as_completed(futures):
                results.append((futures[future], future.result()))
        for _page, data in sorted(results, key=lambda pair: pair[0]):
            _collect_mailer_entries(data, seen, rows, missing)

    return rows, missing


MAILER_SCRIPT = """
<script>
(function () {
  var btn = document.getElementById('copy-tsv');
  if (!btn) return;
  btn.addEventListener('click', function () {
    var ta = document.getElementById('tsv');
    ta.style.display = 'block';
    ta.select();
    try { document.execCommand('copy'); btn.textContent = 'Copied'; }
    catch (e) { btn.textContent = 'Select the box and copy'; }
    ta.style.display = 'none';
  });
})();
</script>
"""


def _render_mailer_page(search_id=MAILER_SEARCH_ID):
    try:
        rows, missing = _fetch_mailer_rows(search_id)
    except Exception as exc:
        return {
            "statusCode": 500,
            "headers": {"Content-Type": "text/plain; charset=utf-8"},
            "body": "Could not build the mailer list: " + str(exc),
        }

    rows, blocked = _split_blocked(rows)
    tsv = "\n".join(r[0] + "\t" + r[1] for r in rows)

    out = []
    out.append(
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        "<title>Daily Brief · GG Admin</title>"
        '<link rel="icon" href="data:image/svg+xml,<svg xmlns=%22http://www.w3.org/2000/svg%22 viewBox=%220 0 100 100%22><text y=%22.9em%22 font-size=%2290%22>📣</text></svg>">'
        "</head>"
        '<body style="font-family:-apple-system,BlinkMacSystemFont,'
        "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
        'font-size:14px;max-width:820px;margin:0 auto;padding:24px;">'
    )
    out.append(
        '<h1 style="font-size:20px;margin:0 0 4px 0;">Weekly Mailer Recipients</h1>'
    )
    src_label = ("&ldquo;S: Weekly Mailer Leads&rdquo;" if search_id == MAILER_SEARCH_ID
                 else "saved search " + str(search_id))
    out.append(
        '<p style="color:#6b7280;margin:0 0 16px 0;">Source: focused list '
        + src_label + " &middot; "
        + str(len(rows))
        + " recipients</p>"
    )
    out.append(
        '<form method="get" style="margin:0 0 16px 0;">'
        '<input type="hidden" name="view" value="mailer">'
        '<input type="hidden" name="list" value="1">'
        '<input type="hidden" name="key" value="' + escape(os.environ.get("BRIEF_PAGE_KEY", ""), quote=True) + '">'
        '<input type="text" name="search" inputmode="numeric" placeholder="Saved search ID" '
        'value="' + (str(search_id) if search_id != MAILER_SEARCH_ID else "") + '" '
        'style="padding:8px 10px;border:1px solid #d1d5db;border-radius:6px;'
        'font-size:14px;font-family:inherit;width:180px;">'
        '<button type="submit" style="margin-left:8px;padding:8px 18px;'
        "border:1px solid #d1d5db;background:#ffffff;color:#374151;"
        "font-size:14px;font-weight:500;border-radius:6px;cursor:pointer;"
        'font-family:inherit;">Load list</button>'
        "</form>"
    )
    out.append(
        '<button type="button" id="copy-tsv" style="padding:8px 18px;'
        "border:1px solid #d1d5db;background:#ffffff;color:#374151;"
        "font-size:14px;font-weight:500;border-radius:6px;cursor:pointer;"
        'font-family:inherit;margin-bottom:16px;">Copy as tab-separated</button>'
    )
    out.append(
        '<textarea id="tsv" style="display:none;position:absolute;left:-9999px;">'
        + escape(tsv)
        + "</textarea>"
    )

    if missing:
        out.append(
            '<div style="background:#f3f4f6;border:1px solid #e5e7eb;'
            'border-radius:6px;padding:12px 14px;margin-bottom:16px;'
            'font-size:13px;color:#4b5563;">'
            "<strong>"
            + str(len(missing))
            + " included with no first name</strong> &mdash; these will read "
            "&ldquo;Hello &mdash;&rdquo; in the merge. Add a first name in the "
            "CRM to fix: "
            + escape(", ".join(missing))
            + "</div>"
        )

    out.append(
        '<table style="border-collapse:collapse;width:100%;font-size:14px;">'
        '<tr><th style="border:1px solid #e5e7eb;padding:6px 10px;'
        'text-align:left;background:#f9fafb;">First Name</th>'
        '<th style="border:1px solid #e5e7eb;padding:6px 10px;'
        'text-align:left;background:#f9fafb;">Email</th></tr>'
    )
    for r in rows:
        out.append(
            '<tr><td style="border:1px solid #e5e7eb;padding:6px 10px;">'
            + escape(r[0])
            + '</td><td style="border:1px solid #e5e7eb;padding:6px 10px;">'
            + escape(r[1])
            + "</td></tr>"
        )
    out.append("</table>")
    if blocked:
        out.append(
            '<h2 id="blocked" style="font-size:16px;margin:24px 0 4px 0;">Blocked (not sent)</h2>'
            '<p style="color:#6b7280;margin:0 0 8px 0;">' + str(len(blocked))
            + " blocked recipients</p>"
            '<table style="border-collapse:collapse;width:100%;font-size:14px;">'
            '<tr><th style="border:1px solid #e5e7eb;padding:6px 10px;'
            'text-align:left;background:#f9fafb;">First Name</th>'
            '<th style="border:1px solid #e5e7eb;padding:6px 10px;'
            'text-align:left;background:#f9fafb;">Email</th></tr>'
        )
        for r in blocked:
            out.append(
                '<tr><td style="border:1px solid #e5e7eb;padding:6px 10px;">'
                + escape(r[0])
                + '</td><td style="border:1px solid #e5e7eb;padding:6px 10px;">'
                + escape(", ".join(dict.fromkeys(_mailer_row_emails(r))))
                + "</td></tr>"
            )
        out.append("</table>")
    out.append(MAILER_SCRIPT)
    out.append("</body></html>")

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "text/html; charset=utf-8"},
        "body": "".join(out),
    }


MAILER_BASE_URL = "https://bddpwqsqvt32ritxpjqlqwhaim0ykbol.lambda-url.us-east-1.on.aws/"
MAILER_PREVIEW_PID = 1259927678
MAILER_SELECTION_KEY = "mailer-selection.json"


def _mailer_token(person_id, deal_id):
    secret = os.environ.get("MAILER_CLICK_SECRET", "")
    msg = str(person_id) + ":" + str(deal_id)
    return hmac.new(secret.encode(), msg.encode(), hashlib.sha256).hexdigest()[:24]


def _mailer_click_url(person_id, deal_id):
    return (
        MAILER_BASE_URL
        + "?view=click&pid=" + str(person_id)
        + "&did=" + str(deal_id)
        + "&t=" + _mailer_token(person_id, deal_id)
    )


def _mailer_fmt_money(v):
    if v is None:
        return ""
    v = float(v)
    if v >= 1_000_000:
        return "$" + ("%.1f" % (v / 1_000_000)).rstrip("0").rstrip(".") + "M"
    if v >= 1_000:
        return "$" + ("%.0f" % (v / 1_000)) + "K"
    return "$" + ("%.0f" % v)


def _mailer_size(deal):
    lo = _cf_number(deal, CF_TICKET_MIN)
    hi = _cf_number(deal, CF_TICKET_MAX)
    if lo and hi and lo == hi:
        return _mailer_fmt_money(lo)
    if lo and hi:
        return _mailer_fmt_money(lo) + " – " + _mailer_fmt_money(hi)
    if hi:
        return "up to " + _mailer_fmt_money(hi)
    if lo:
        return "from " + _mailer_fmt_money(lo)
    return "—"


def _mailer_eligible(deals, buyer_counts=None, s3=None):
    sells, buys = [], []
    vis = _visibility_map(deals, s3) if s3 is not None else None
    for d in deals:
        if _stage_id(d) not in (STAGE_FIRM, STAGE_INQUIRY):
            continue
        if _deal_visibility(d, vis) in VIS_NO_MAILER:
            continue
        if _is_no_solicit(_company_name(d) or _deal_title(d)):
            continue
        side = _deal_side(d)
        if side == "SELL":
            sells.append(d)
        elif side == "BUY":
            buys.append(d)

    def _key(d):
        name = (_company_name(d) or _deal_title(d) or "").strip().lower()
        n_buyers = (buyer_counts or {}).get(name, 0)
        return (n_buyers, _cf_number(d, CF_TICKET_MAX) or 0)

    sells.sort(key=_key, reverse=True)
    buys.sort(key=lambda d: (_company_name(d) or _deal_title(d)).strip().lower())
    return sells, buys


def _load_mailer_selection(s3):
    try:
        doc = _fetch_json(s3, MAILER_SELECTION_KEY)
        return {str(x) for x in (doc.get("deal_ids") or [])}
    except Exception:
        return set()


def _save_mailer_selection(deal_ids):
    boto3.client("s3", region_name=S3_REGION).put_object(
        Bucket=S3_BUCKET, Key=MAILER_SELECTION_KEY,
        Body=json.dumps({"deal_ids": sorted(deal_ids),
                         "saved_at": datetime.now(timezone.utc).isoformat()}).encode("utf-8"),
        ContentType="application/json",
    )


_LOGO_CACHE = {}


def _mailer_logo_url(name):
    if not name:
        return None
    if name in _LOGO_CACHE:
        return _LOGO_CACHE[name]
    url = "https://bannerlogos.s3.us-east-1.amazonaws.com/" + urllib.parse.quote(name) + ".png"
    try:
        req = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(req, timeout=3) as resp:
            ok = resp.status == 200
    except Exception:
        ok = False
    _LOGO_CACHE[name] = url if ok else None
    return _LOGO_CACHE[name]


def _mailer_logo_img(logos, deal):
    url = _mailer_logo_url(_company_name(deal) or _deal_title(deal))
    if not url:
        return ""
    return ('<img src="' + escape(url, quote=True)
            + '" width="16" height="16" alt="" '
            'style="vertical-align:-3px;margin-right:6px;border:0;object-fit:contain;">')


def _mailer_buy_companies(s3, counts):
    display = {}
    try:
        for k in ((_fetch_json(s3, "interest_people.json") or {}).get("buy") or {}):
            nm = (str(k) or "").strip()
            if nm:
                display[nm.lower()] = nm
    except Exception:
        pass
    try:
        for c in (_fetch_json(s3, "companies.json") or {}).get("companies", []) or []:
            nm = (c.get("name") or "").strip()
            if nm:
                display[nm.lower()] = nm
    except Exception:
        pass
    out = []
    for key, n in counts.items():
        if n >= 5 and not _is_no_solicit(display.get(key, key)):
            out.append((display.get(key, key), n))
    out.sort(key=lambda t: (-t[1], t[0].lower()))
    return out


def _mailer_buyer_counts(s3):
    try:
        buy = (_fetch_json(s3, "interest_people.json") or {}).get("buy") or {}
    except Exception:
        return {}
    counts = {}
    for name, ids in buy.items():
        if isinstance(ids, list):
            counts[name.strip().lower()] = len(ids)
    return counts


def _mailer_table(title, rows, person_id, buyer_counts=None, logos=None):
    th = (
        'style="text-align:left;padding:8px 10px;border-bottom:2px solid #1f2937;'
        'font-size:12px;letter-spacing:.04em;text-transform:uppercase;color:#374151;"'
    )
    td = 'style="padding:9px 10px;border-bottom:1px solid #e5e7eb;font-size:14px;color:#1f2937;"'
    out = [
        '<h2 style="font-size:16px;margin:28px 0 8px 0;color:#111827;">' + escape(title) + "</h2>",
        '<table style="border-collapse:collapse;width:100%;">',
        "<tr><th " + th + ">Company (Click for Details)</th><th " + th + ">Structure</th>"
        "<th " + th + ">Size</th></tr>",
    ]
    if not rows:
        out.append("<tr><td " + td + ' colspan="3">None this week</td></tr>')
    for d in rows:
        href = _mailer_click_url(person_id, d.get("id"))
        name = escape(_company_name(d) or _deal_title(d))
        if buyer_counts is not None:
            n = buyer_counts.get(_normalize_id(_company_id(d)), 0)
            if n:
                name += " (" + str(n) + " buyer" + ("" if n == 1 else "s") + ")"
        out.append(
            "<tr>"
            "<td " + td + '><a href="' + href + '" style="color:#1d4ed8;font-weight:600;text-decoration:none;">' + name + "</a></td>"
            "<td " + td + ">" + escape(_deal_structure_label(d) or "—") + "</td>"
            "<td " + td + ">" + escape(_mailer_size(d)) + "</td>"
            "</tr>"
        )
    out.append("</table>")
    return "".join(out)


def _mailer_buy_table(title, companies, person_id, buyer_counts=None, logos=None):
    td = 'style="padding:9px 10px;border-bottom:1px solid #e5e7eb;font-size:14px;color:#1f2937;"'
    out = [
        '<h2 style="font-size:16px;margin:28px 0 8px 0;color:#111827;">' + escape(title) + "</h2>",
        '<table style="border-collapse:collapse;width:100%;">',
    ]
    if not companies:
        out.append("<tr><td " + td + ">None this week</td></tr>")
    for name, n in sorted(companies, key=lambda t: (-(t[1] or 0), t[0].lower())):
        href = _mailer_click_url_co(person_id, name)
        buyers = str(n) + " Buyer" + ("" if n == 1 else "s") if n else "Buyers waiting"
        out.append(
            "<tr><td " + td + '><span style="font-weight:600;">' + escape(name) + "</span>"
            " &mdash; " + buyers + ' &mdash; <a href="' + href
            + '" style="color:#1d4ed8;font-weight:600;text-decoration:none;">Make an offer</a></td></tr>'
        )
    out.append("</table>")
    return "".join(out)


# ── Live bids in the weekly (Chad, Dec 29 2026) ──────────────────────────────
# A ticked Buy deal is shown as a real bid (price, size, structure), never who is bidding.
BID_FRESH_DAYS = 90
CF_LAST_CONFIRMED = "custom_label_4012491"


def _bid_date(deal):
    """Newest of Last Confirmed and created_at. Never updated_at: bulk edits move it."""
    out = None
    for v in (_cf(deal, CF_LAST_CONFIRMED), deal.get("created_at")):
        m = re.match(r"\s*(\d{4})[/-](\d{1,2})[/-](\d{1,2})", str(v or ""))
        if m:
            try:
                d = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            except ValueError:
                continue
            out = d if out is None or d > out else out
    return out


def _mailer_live_bids(buys, today=None):
    """Buy deals fit to show as bids: a price or a size, and confirmed or created in the last
    BID_FRESH_DAYS. Checked again at send time, so a stale tick is never sent."""
    today = today or datetime.now(timezone.utc).date()
    out = []
    for d in buys:
        when = _bid_date(d)
        if when is None or (today - when).days > BID_FRESH_DAYS:
            continue
        if not ((_cf_number(d, CF_GROSS) or 0) > 0 or _cf_number(d, CF_TICKET_MIN) or _cf_number(d, CF_TICKET_MAX)):
            continue
        out.append(d)
    out.sort(key=lambda d: (0 if (_cf_number(d, CF_GROSS) or 0) > 0 else 1,
                            (_company_name(d) or _deal_title(d)).strip().lower(),
                            -(_cf_number(d, CF_GROSS) or 0)))
    return out


def _bid_price_text(deal):
    v = _cf_number(deal, CF_GROSS)
    return _fmt_price(v) if v and v > 0 else "Open to offers"


def _mailer_bid_table(title, bids, person_id):
    if not bids:
        return ""
    th = (
        'style="text-align:left;padding:8px 10px;border-bottom:2px solid #1f2937;'
        'font-size:12px;letter-spacing:.04em;text-transform:uppercase;color:#374151;"'
    )
    td = 'style="padding:9px 10px;border-bottom:1px solid #e5e7eb;font-size:14px;color:#1f2937;"'
    out = [
        '<h2 style="font-size:16px;margin:28px 0 8px 0;color:#111827;">' + escape(title) + "</h2>",
        '<table style="border-collapse:collapse;width:100%;">',
        "<tr><th " + th + ">Company</th><th " + th + ">Bid</th><th " + th + ">Size</th>"
        "<th " + th + ">Structure</th></tr>",
    ]
    for d in bids:
        name = _company_name(d) or _deal_title(d)
        # The company link, not the deal link: "Make an offer" is the sellers' button and
        # never records a Buy Interest.
        out.append(
            "<tr><td " + td + '><span style="font-weight:600;">' + escape(name) + "</span><br>"
            '<a href="' + _mailer_click_url_co(person_id, name)
            + '" style="color:#1d4ed8;font-size:13px;font-weight:600;text-decoration:none;">Make an offer</a></td>'
            "<td " + td + ">" + escape(_bid_price_text(d)) + "</td>"
            "<td " + td + ">" + escape(_mailer_size(d)) + "</td>"
            "<td " + td + ">" + escape(_deal_structure_label(d) or "—") + "</td></tr>"
        )
    out.append("</table>")
    return "".join(out)


def _mailer_buys_without_bids(buys, bids):
    """A company shown as a real bid isn't repeated in the "N Buyers" list."""
    shown = {_norm_company(_company_name(d) or _deal_title(d)) for d in bids}
    return [t for t in buys if _norm_company(t[0]) not in shown]


WEEKLY_NOTE_KEY = "weekly-note.json"


def _load_weekly_note(s3):
    try:
        return str(_fetch_json(s3, WEEKLY_NOTE_KEY).get("note") or "")
    except Exception:
        return ""


def _save_weekly_note(s3, note):
    """Best effort: a failed write is logged and never blocks a send (the note in hand is still used)."""
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=WEEKLY_NOTE_KEY,
                      Body=json.dumps({"note": note, "saved_at": datetime.now(timezone.utc).isoformat()}).encode("utf-8"),
                      ContentType="application/json")
    except Exception as e:
        print(f"weekly note save failed: {e}")


def _weekly_note_html(note):
    paras = [p.strip() for p in re.split(r"\n[ \t]*\n", (note or "").replace("\r\n", "\n").replace("\r", "\n"))]
    return "".join('<p style="font-size:15px;margin:0 0 16px 0;">'
                   + escape(p).replace("\n", "<br>") + "</p>" for p in paras if p)


def _render_mailer_email(first_name, person_id, sells, buys, buyer_counts=None, logos=None, note="",
                         bids=None):
    greet = "Hello " + escape(first_name) + "," if first_name else "Hello,"
    return (
        '<div style="font-family:-apple-system,BlinkMacSystemFont,\'Segoe UI\',Roboto,'
        'Helvetica,Arial,sans-serif;max-width:680px;margin:0 auto;padding:24px;color:#1f2937;">'
        + '<a href="' + MAILER_BASE_URL + '?view=click&pid=' + str(person_id)
        + '&hp=1&t=' + _mailer_token(person_id, "hp") + '" '
        'style="display:none;visibility:hidden;color:#ffffff;font-size:1px;">&#8203;</a>'
        '<h1 style="font-size:18px;margin:0 0 18px 0;color:#111827;">Pre-IPO Secondary '
        "Opportunities from the Gracia Group</h1>"
        '<table role="presentation" width="100%" style="border-collapse:collapse;margin:0 0 20px 0;"><tr>'
        '<td valign="top">'
        '<p style="font-size:15px;margin:0 0 16px 0;">' + greet + "</p>"
        + _weekly_note_html(note) +
        '<p style="font-size:15px;margin:0 0 16px 0;">See this week&rsquo;s trades for '
        "accredited investors below. If you are looking for something that isn&rsquo;t listed, "
        "just let me know.</p>"
        '<p style="font-size:15px;margin:0;">Live orders this week. '
        "Click any company to see full details.</p>"
        "</td>"
        "</tr></table>"
        + _mailer_table("Sell orders — current availability", sells, person_id, None, logos)
        + _mailer_bid_table("Live bids", bids or [], person_id)
        + _mailer_buy_table("Buy orders — active demand", _mailer_buys_without_bids(buys, bids or []),
                            person_id, buyer_counts, logos)
        + MAILER_SIGNATURE_HTML
        + _weekly_unsub_footer_html(person_id)
        + "</div>"
    )


# ── Weekly mailer unsubscribe ────────────────────────────────────────────────
# Footer link -> GET shows a confirm page (never writes; scanners prefetch links) ->
# the button opens a pop-up -> "Yes, confirm" there POSTs with &confirm=yes (real,
# trusted presses only) -> that ALWAYS counts, whatever network it came from
# (Dec 28 2026: iCloud Private Relay, Cloudflare WARP and Starlink users were told
# "You're unsubscribed" while the data-center check dropped the request). A POST
# without the pop-up's confirm still needs _classify_click == human -> the person goes on the S3
# suppression list FIRST (this is what keeps them off every bulk list send), then
# Pipeline Weekly Newsletter -> Unsubscribed, a Pipeline note and an email to Chad.
WEEKLY_UNSUB_KEY = "mailer-unsubscribed.json"   # {"pids": {pid: {...}}, "emails": {email: pid}}
NEWSLETTER_UNSUBSCRIBED = 6609023               # Weekly Newsletter option "Unsubscribed"


def _weekly_unsub_url(person_id):
    return (MAILER_BASE_URL + "?view=unsub&pid=" + str(person_id)
            + "&t=" + _mailer_token(person_id, "unsub"))


def _weekly_unsub_footer_html(person_id):
    if _normalize_id(person_id) is None:
        return ""
    return ('<p style="font-size:12px;color:#6b7280;margin:16px 0 0 0;">'
            "Don&rsquo;t want these weekly updates? "
            '<a href="' + _weekly_unsub_url(person_id).replace("&", "&amp;") + '" '
            'style="color:#6b7280;text-decoration:underline;">Unsubscribe</a></p>')


def _load_unsubscribed(s3):
    """Suppression list. Missing file = nobody yet; any other read error raises,
    so a bulk send never goes out without it."""
    try:
        data = _fetch_json(s3, WEEKLY_UNSUB_KEY)
    except Exception as e:
        code = (getattr(e, "response", None) or {}).get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404") or "NoSuchKey" in str(e):
            return {"pids": {}, "emails": {}}
        raise
    if not isinstance(data, dict):
        data = {}
    if not isinstance(data.get("pids"), dict):
        data["pids"] = {}
    if not isinstance(data.get("emails"), dict):
        data["emails"] = {}
    return data


def _row_unsubscribed(row, unsub):
    pid = _normalize_id(row[2]) if len(row) > 2 else None
    if pid is not None and str(pid) in unsub.get("pids", {}):
        return True
    emails = unsub.get("emails", {})
    return any(isinstance(e, str) and e.strip().lower() in emails for e in _mailer_row_emails(row))


_UNSUB_SCRIPT = (
    '<div id="ask" role="dialog" aria-modal="true" aria-labelledby="askt" style="display:none;position:fixed;'
    'inset:0;background:rgba(17,24,39,.55);align-items:center;justify-content:center;padding:24px;">'
    '<div style="background:#ffffff;border-radius:12px;max-width:380px;padding:28px 24px;">'
    '<h2 id="askt" style="font-size:19px;margin:0 0 18px 0;">Are you sure?</h2>'
    '<button type="button" id="yes" style="background:#3d5a73;color:#ffffff;font-size:15px;font-weight:600;'
    'padding:12px 22px;border:none;border-radius:6px;cursor:pointer;font-family:inherit;margin:0 8px 8px 0;">'
    'Yes, confirm</button>'
    '<button type="button" id="no" style="background:#ffffff;color:#374151;font-size:15px;font-weight:600;'
    'padding:11px 22px;border:1px solid #d1d5db;border-radius:6px;cursor:pointer;font-family:inherit;">'
    'Cancel</button></div></div>'
    '<script>(function(){var $=function(i){return document.getElementById(i);},b=$("go"),ask=$("ask");'
    'function close(){ask.style.display="none";b.focus();}'
    'b.addEventListener("click",function(e){if(!e.isTrusted)return;ask.style.display="flex";$("yes").focus();});'
    '$("no").addEventListener("click",close);'
    'document.addEventListener("keydown",function(e){if(e.key==="Escape"&&ask.style.display==="flex")close();});'
    '$("yes").addEventListener("click",function(e){if(!e.isTrusted)return;ask.style.display="none";'
    'b.disabled=true;b.textContent="One moment\\u2026";'
    'fetch(window.location.href.split("#")[0]+"&confirm=yes",{method:"POST"})'
    ".then(function(r){return r.json();})"
    '.then(function(j){$("msg").innerHTML=j.message||"Done.";'
    '$("sub").style.display="none";b.style.display="none";})'
    '.catch(function(){$("msg").innerHTML='
    '"Something went wrong &mdash; please reply to any of our emails and we&rsquo;ll remove you.";'
    'b.style.display="none";});});})();</script>'
)


def _weekly_unsub_page():
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"},
            "body": ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width, initial-scale=1">'
                     '<meta name="robots" content="noindex">'
                     "<title>Weekly updates</title></head>"
                     '<body style="font-family:-apple-system,BlinkMacSystemFont,'
                     "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
                     'max-width:560px;margin:80px auto;padding:0 24px;text-align:center;">'
                     '<h1 id="msg" style="font-size:22px;">Unsubscribe from the weekly updates?</h1>'
                     '<p id="sub" style="font-size:15px;color:#374151;">Confirm below and we&rsquo;ll '
                     "stop sending the weekly Pre-IPO Highlights email.</p>"
                     '<p><button type="button" id="go" style="background:#3d5a73;color:#ffffff;font-size:15px;'
                     'font-weight:600;padding:12px 24px;border:none;border-radius:6px;cursor:pointer;'
                     'font-family:inherit;">Unsubscribe</button></p>'
                     "<noscript>Please reply to any of our emails and we&rsquo;ll remove you.</noscript>"
                     '<p style="color:#6b7280;font-size:14px;">Chad Gracia &middot; Gracia Group '
                     "&middot; Rainmaker Securities</p>" + _UNSUB_SCRIPT + "</body></html>")}


def _json_msg(ok, message):
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": ok, "message": message})}


def _handle_weekly_unsub(params, method="GET", meta=None):
    pid_raw = str(params.get("pid") or "").strip()
    token = str(params.get("t") or "").strip()
    if not pid_raw.isdigit():
        return {"statusCode": 400, "body": "Bad link"}
    if not hmac.compare_digest(token, _mailer_token(pid_raw, "unsub")):
        return {"statusCode": 403, "body": "Invalid link"}
    pid = int(pid_raw)
    if method != "POST":
        return _weekly_unsub_page()
    done = _json_msg(True, "You&rsquo;re unsubscribed from the weekly updates.")
    ses = boto3.client("ses", region_name=SES_REGION)
    person_url = "https://app.pipelinecrm.com/people/" + str(pid)

    def _tell_chad(subject, text):
        try:
            ses.send_email(Source=FROM_ADDR, Destination={"ToAddresses": TO_ADDRS},
                           Message={"Subject": {"Data": subject, "Charset": "UTF-8"},
                                    "Body": {"Text": {"Data": text, "Charset": "UTF-8"}}})
        except Exception as e:
            print(f"weekly unsub notify failed pid={pid}: {type(e).__name__}")

    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        verdict = _classify_click(s3, meta, pid)      # always logged
        if verdict != "human" and params.get("confirm") != "yes":
            _tell_chad("Weekly unsubscribe: check person " + str(pid),
                       "Someone pressed Unsubscribe on the weekly mailer for person " + str(pid)
                       + ", but without confirming in the pop-up, and the click looked automated, "
                         "so nothing was changed.\n"
                       "If this is a real request, set Weekly Newsletter to Unsubscribed by hand.\n\n"
                       "Person: " + person_url + "\n")
            return _json_msg(False, "We couldn&rsquo;t confirm that. Please reply to any of our "
                                    "emails and we&rsquo;ll remove you.")
        who, who_email, jwt = "Person " + str(pid), "", None
        try:
            jwt = get_jwt()
            cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
            person = cur["data"] if cur.get("status") == 200 and isinstance(cur.get("data"), dict) else {}
            who = _person_full_name(person) or who
            who_email = _person_email(person) or ""
        except Exception as e:
            print(f"weekly unsub person lookup failed pid={pid}: {type(e).__name__}")
        now_iso = datetime.now(timezone.utc).isoformat()
        unsub = _load_unsubscribed(s3)
        unsub["pids"][str(pid)] = {"name": who, "email": who_email, "at": now_iso}
        if who_email:
            unsub["emails"][who_email.strip().lower()] = str(pid)
        s3.put_object(Bucket=S3_BUCKET, Key=WEEKLY_UNSUB_KEY,
                      Body=json.dumps(unsub).encode("utf-8"), ContentType="application/json")
        pipeline_ok = False
        if jwt:
            try:
                r = call_pipeline_api("PUT", f"/people/{pid}.json",
                                      {"person": {"custom_fields": {CF_NEWSLETTER: NEWSLETTER_UNSUBSCRIBED}}},
                                      jwt=jwt)
                pipeline_ok = r.get("status") == 200
                call_pipeline_api("POST", "/notes.json",
                                  {"note": {"content": "Unsubscribed from the weekly mailer via email link "
                                                       + now_iso[:10],
                                            "note_category_id": 69759, "person_id": pid}},
                                  jwt=jwt)
            except Exception as e:
                print(f"weekly unsub pipeline write failed pid={pid}: {type(e).__name__}")
        _tell_chad("Weekly unsubscribe: " + who,
                   who + " (" + who_email + ") unsubscribed from the weekly mailer.\n"
                   "They are on the suppression list and will be skipped on every bulk list send.\n"
                   + ("Pipeline Weekly Newsletter set to Unsubscribed.\n" if pipeline_ok else
                      "Pipeline update FAILED: set Weekly Newsletter to Unsubscribed by hand.\n")
                   + "\nPerson: " + person_url + "\n")
        return done
    except Exception as e:
        print(f"weekly unsub failed pid={pid_raw}: {type(e).__name__}")
        _tell_chad("Weekly unsubscribe FAILED: person " + str(pid),
                   "An unsubscribe for person " + str(pid) + " could not be saved. "
                   "Please unsubscribe them by hand.\n\nPerson: " + person_url + "\n")
        return _json_msg(False, "Something went wrong &mdash; please reply to any of our "
                                "emails and we&rsquo;ll remove you.")


CF_PERSON_DAILY_MAILER = "custom_label_4006998"
DAILY_MAILER_SUBSCRIBED = 7203960
DAILY_MAILER_UNSUBSCRIBED = 7203961
DAILY_MAILER_HOLD = 7203962


SCANNER_UA_MARKERS = ("bot", "scan", "crawl", "spider", "preview", "proofpoint",
                      "barracuda", "mimecast", "safelink", "urldefense", "python-requests",
                      "curl", "wget", "headlesschrome", "phantomjs", "validator", "monitor")
_SCANNER_SET_KEY = "mailer-scanner-pids.json"
_SCANNER_EVENTS_KEY = "_events"   # {pid: [{"ip", "ts", "reason"}]} — last 24h of flags
_SCANNER_LEGACY_KEY = "_legacy"   # {day: [pids]} flagged before ip/ts were recorded
_SCANNER_SAME_IP_SECS = 86400
_SCANNER_ANY_IP_SECS = 600
_VELOCITY_PREFIX = "click-velocity/"


def _http_meta(event):
    http = ((event.get("requestContext") or {}).get("http") or {})
    return {"ip": http.get("sourceIp") or "", "ua": http.get("userAgent") or ""}


def _ua_is_automated(ua):
    u = (ua or "").strip().lower()
    if not u:
        return True
    return any(m in u for m in SCANNER_UA_MARKERS)


def _scanner_day_key():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _load_scanner_set(s3):
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=_SCANNER_SET_KEY)
        return set(json.loads(obj["Body"].read()).get(_scanner_day_key(), []))
    except Exception:
        return set()


def _scanner_prev_reason(s3, pid, ip, now):
    """Reason string if this person was flagged from the same IP in the last 24h or from
    any IP in the last 10 min (old entries without ip/ts count as same IP for their day),
    else None."""
    try:
        data = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=_SCANNER_SET_KEY)["Body"].read())
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    day = _scanner_day_key()
    events = data.get(_SCANNER_EVENTS_KEY)
    legacy = data.get(_SCANNER_LEGACY_KEY) if isinstance(data.get(_SCANNER_LEGACY_KEY), dict) else {}
    if not isinstance(events, dict):
        # Old-format file: every pid on today's list is a legacy entry.
        legacy = {day: data.get(day, [])}
        events = {}
    ip = str(ip or "").strip()
    for e in events.get(str(pid)) or []:
        try:
            age = now - float(e.get("ts"))
        except Exception:
            continue
        if 0 <= age < _SCANNER_SAME_IP_SECS and str(e.get("ip") or "").strip() == ip:
            return "previously flagged (same IP)"
    for e in events.get(str(pid)) or []:
        try:
            age = now - float(e.get("ts"))
        except Exception:
            continue
        if 0 <= age < _SCANNER_ANY_IP_SECS:
            return "previously flagged (<10 min)"
    if any(str(p) == str(pid) for p in (legacy.get(day) or [])):
        return "previously flagged (same IP)"
    return None


def _flag_scanner(s3, pid, reason, meta=None, alert=True):
    day = _scanner_day_key()
    try:
        try:
            obj = s3.get_object(Bucket=S3_BUCKET, Key=_SCANNER_SET_KEY)
            data = json.loads(obj["Body"].read())
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}
        pids = set(data.get(day, []))
        is_new = pid not in pids
        pids.add(pid)
        now = datetime.now(timezone.utc).timestamp()
        events = data.get(_SCANNER_EVENTS_KEY)
        legacy = data.get(_SCANNER_LEGACY_KEY)
        if not isinstance(legacy, dict):
            legacy = {}
        if not isinstance(events, dict):
            # Old-format file (day lists only): today's pids have no ip/ts, so keep them
            # as legacy entries that stay "same IP" for the rest of their day.
            events = {}
            if data.get(day):
                legacy[day] = sorted(set(legacy.get(day, [])) | set(data.get(day, [])))
        events = {k: [e for e in v if isinstance(e, dict) and now - float(e.get("ts") or 0) < 86400][-50:]
                  for k, v in events.items() if isinstance(v, list)}
        events = {k: v for k, v in events.items() if v}
        events.setdefault(str(pid), []).append(
            {"ip": str((meta or {}).get("ip") or "").strip(), "ts": now, "reason": reason})
        legacy = {d: v for d, v in legacy.items() if d == day}
        out = {day: sorted(pids), _SCANNER_EVENTS_KEY: events}
        if legacy:
            out[_SCANNER_LEGACY_KEY] = legacy
        s3.put_object(Bucket=S3_BUCKET, Key=_SCANNER_SET_KEY,
                      Body=json.dumps(out).encode("utf-8"),
                      ContentType="application/json")
        if alert and is_new:
            ua = (meta or {}).get("ua", "")
            ip = (meta or {}).get("ip", "")
            boto3.client("ses", region_name=SES_REGION).send_email(
                Source=FROM_ADDR, Destination={"ToAddresses": TO_ADDRS},
                Message={"Subject": {"Data": "Mailer scanner flagged: person " + str(pid), "Charset": "UTF-8"},
                         "Body": {"Text": {"Data": ("Person " + str(pid) + " classified as automated ("
                                  + reason + ").\nUA: " + ua + "\nIP: " + ip
                                  + "\nFurther clicks from this IP (24h) or any IP (10 min) are logged but not counted.\n"
                                  + "Person: https://app.pipelinecrm.com/people/" + str(pid) + "\n"),
                                  "Charset": "UTF-8"}}})
    except Exception as e:
        print(f"_flag_scanner failed pid={pid}: {e}")


_SEND_TIMES_KEY = "mailer-send-times.json"
_IP_CACHE_PREFIX = "ip-cache/"
_CLICK_LOG_PREFIX = "click-log/"
_DC_ORG_MARKERS = ("amazon", "aws", "microsoft", "azure", "google", "oracle cloud", "digitalocean",
                   "hetzner", "ovh", "linode", "akamai", "vultr", "proofpoint", "mimecast",
                   "barracuda", "zscaler", "palo alto", "fortinet", "sophos", "trend micro",
                   "broadcom", "symantec", "cloudflare", "fastly", "hosting", "datacenter",
                   "data center", "servers", "vps")
# Privacy / satellite networks ordinary people browse from. Their traffic leaves through
# Cloudflare, Akamai or Fastly, so the vendor markers and the hosting flag both misread it.
# Matched on the network name only; "Cloudflare" alone stays a data center.
_CONSUMER_NET_MARKERS = ("icloud private relay", "cloudflare warp", "starlink", "spacex")
_MOBILE_UA_MARKERS = ("iphone", "ipad", "android", "mobile")


def _load_send_times(s3):
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=_SEND_TIMES_KEY)
        return json.loads(obj["Body"].read()) or {}
    except Exception:
        return {}


def _merge_send_times(s3, new_times):
    if not new_times:
        return
    try:
        data = _load_send_times(s3)
        cutoff = datetime.now(timezone.utc).timestamp() - 3 * 86400
        data = {p: t for p, t in data.items() if float(t) > cutoff}
        data.update(new_times)
        s3.put_object(Bucket=S3_BUCKET, Key=_SEND_TIMES_KEY,
                      Body=json.dumps(data).encode("utf-8"), ContentType="application/json")
    except Exception as e:
        print(f"send-times merge failed: {e}")


def _ip_is_datacenter(s3, ip, ua=""):
    """Return (is_dc, org). Data-center verdict requires either a known cloud/security
    vendor in the network name, or the lookup's hosting flag combined with a desktop
    browser. Hosting flag alone is NOT enough — residential ISPs in some regions are
    mislabelled as hosting. Consumer relays (iCloud Private Relay, Cloudflare WARP, Starlink)
    are never a data center; the other click checks still apply. Unknown/failed lookups return (False, '')."""
    ip = str(ip or "").strip()
    if not ip:
        return False, ""
    ckey = _IP_CACHE_PREFIX + ip.replace(":", "_") + ".json"
    now = datetime.now(timezone.utc).timestamp()
    kw, host, org = False, False, ""
    cached = False
    try:
        c = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=ckey)["Body"].read())
        if "host" in c and now - float(c.get("at", 0)) < 7 * 86400:
            kw, host, org = bool(c.get("kw")), bool(c.get("host")), str(c.get("org") or "")
            cached = True
    except Exception:
        pass
    if not cached:
        try:
            req = urllib.request.Request(
                "http://ip-api.com/json/" + ip + "?fields=status,hosting,org,as,isp",
                headers={"User-Agent": "gracia-mailer/1.0"})
            with urllib.request.urlopen(req, timeout=3) as r:
                j = json.loads(r.read().decode("utf-8"))
            if j.get("status") == "success":
                org = " | ".join(str(j.get(k) or "") for k in ("org", "as", "isp"))
                low = org.lower()
                kw = any(m in low for m in _DC_ORG_MARKERS)
                host = bool(j.get("hosting"))
                try:
                    s3.put_object(Bucket=S3_BUCKET, Key=ckey,
                                  Body=json.dumps({"at": now, "kw": kw, "host": host, "org": org}).encode("utf-8"),
                                  ContentType="application/json")
                except Exception:
                    pass
        except Exception as e:
            print(f"ip lookup failed {ip}: {e}")
    # Checked on the saved name too, so entries cached before this rule are read correctly.
    if any(m in org.lower() for m in _CONSUMER_NET_MARKERS):
        return False, org
    mobile = any(m in (ua or "").lower() for m in _MOBILE_UA_MARKERS)
    dc = kw or (host and not mobile)
    return dc, org


def _log_click(s3, pid, did, meta, verdict, reason, secs_since_send, org):
    try:
        now = datetime.now(timezone.utc)
        key = (_CLICK_LOG_PREFIX + now.strftime("%Y-%m-%d") + "/"
               + now.strftime("%H%M%S%f") + "-" + str(pid) + ".json")
        s3.put_object(Bucket=S3_BUCKET, Key=key, ContentType="application/json",
                      Body=json.dumps({"ts": now.isoformat(), "pid": pid, "did": did,
                                       "ip": (meta or {}).get("ip", ""), "ua": (meta or {}).get("ua", ""),
                                       "secs_since_send": secs_since_send, "verdict": verdict,
                                       "reason": reason, "org": org}).encode("utf-8"))
    except Exception as e:
        print(f"click log failed pid={pid}: {e}")


def _classify_click(s3, meta, pid, did=None):
    """Return 'human' or 'scanner'. Layers, in order: previously flagged (same IP in 24h
    or any IP in 10 min), scanner UA,
    data-center / security-vendor IP, time-to-click (<20s after this recipient's own
    delivery), per-IP fan-out (5+ recipients in 15 min), per-person velocity
    (4+ clicks in 10s). Every click is logged to S3 with its verdict."""
    verdict, reason, org, secs = "human", "", "", None
    try:
        now = datetime.now(timezone.utc).timestamp()
        ip = str((meta or {}).get("ip") or "").strip()
        ua = (meta or {}).get("ua", "")
        st = _load_send_times(s3).get(str(pid))
        if st is not None:
            secs = round(now - float(st), 1)
        prev = _scanner_prev_reason(s3, pid, ip, now)
        if prev:
            verdict, reason = "scanner", prev
        elif meta is not None and _ua_is_automated(ua):
            verdict, reason = "scanner", "scanner user-agent"
            _flag_scanner(s3, pid, reason, meta, alert=False)
        else:
            dc, org = _ip_is_datacenter(s3, ip, ua)
            if dc:
                verdict, reason = "scanner", "data-center IP (" + org + ")"
                _flag_scanner(s3, pid, reason, meta, alert=False)
            elif secs is not None and 0 <= secs < 20:
                verdict, reason = "scanner", "clicked " + str(secs) + "s after delivery"
                _flag_scanner(s3, pid, reason, meta, alert=False)
        if verdict == "human" and ip:
            ipkey = "ip-velocity/" + ip.replace(":", "_") + ".json"
            hits = {}
            try:
                hits = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=ipkey)["Body"].read())
            except Exception:
                hits = {}
            hits = {p: t for p, t in hits.items() if now - float(t) < 900}
            hits[str(pid)] = now
            try:
                s3.put_object(Bucket=S3_BUCKET, Key=ipkey, Body=json.dumps(hits).encode("utf-8"),
                              ContentType="application/json")
            except Exception:
                pass
            if len(hits) >= 5:
                verdict, reason = "scanner", "IP " + ip + " reached " + str(len(hits)) + " recipients in 15 min"
                _flag_scanner(s3, pid, reason, meta, alert=(len(hits) == 5))
        if verdict == "human":
            key = _VELOCITY_PREFIX + str(pid) + ".json"
            times = []
            try:
                times = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
            except Exception:
                pass
            times = [t for t in times if now - t < 600][-19:] + [now]
            try:
                s3.put_object(Bucket=S3_BUCKET, Key=key, Body=json.dumps(times).encode("utf-8"),
                              ContentType="application/json")
            except Exception:
                pass
            recent = [t for t in times if now - t <= 10]
            if len(recent) >= 4:
                verdict, reason = "scanner", str(len(recent)) + " clicks in 10 seconds"
                _flag_scanner(s3, pid, reason, meta)
    except Exception as e:
        print(f"_classify_click failed pid={pid}: {e}")
    _log_click(s3, pid, did, meta, verdict, reason, secs, org)
    return verdict


def _handle_mailer_honeypot(params, meta=None):
    pid_raw = str(params.get("pid") or "").strip()
    token = str(params.get("t") or "").strip()
    if not pid_raw.isdigit() or not hmac.compare_digest(token, _mailer_token(pid_raw, "hp")):
        return {"statusCode": 400, "body": ""}
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        _flag_scanner(s3, int(pid_raw), "honeypot link fetched", meta, alert=False)
    except Exception as e:
        print(f"honeypot flag failed: {e}")
    return {"statusCode": 204, "headers": {}, "body": ""}


def _click_interstitial(dest, label="the order"):
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8",
                        "Cache-Control": "no-store"},
            "body": ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width, initial-scale=1">'
                     '<meta name="robots" content="noindex">'
                     "<title>One moment&hellip;</title></head>"
                     '<body style="font-family:-apple-system,BlinkMacSystemFont,'
                     "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
                     'max-width:560px;margin:80px auto;padding:0 24px;text-align:center;">'
                     '<p style="font-size:16px;">Taking you to ' + escape(label) + '&hellip;</p>'
                     '<p><a href="' + dest + '" style="color:#3d5a73;">Continue</a></p>'
                     "<script>try{navigator.sendBeacon(window.location.href);}catch(e){}"
                     "window.location.replace(" + json.dumps(dest) + ");</script>"
                     "</body></html>")}


def _click_no_solicit_page():
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8",
                        "Cache-Control": "no-store"},
            "body": ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width, initial-scale=1">'
                     '<meta name="robots" content="noindex">'
                     "<title>Rainmaker Securities</title></head>"
                     '<body style="font-family:-apple-system,BlinkMacSystemFont,'
                     "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
                     'max-width:560px;margin:80px auto;padding:0 24px;text-align:center;">'
                     '<p style="font-size:16px;">Rainmaker Securities does not work on any '
                     "matters involving OpenEvidence.</p>"
                     "<script>try{navigator.sendBeacon(window.location.href);}catch(e){}</script>"
                     "</body></html>")}


def _click_email_page(co_name):
    co = str(co_name)
    mailto = ("mailto:cgracia@rainmakersecurities.com?subject="
              + quote(co + " — please send details")
              + "&body=" + quote("Hi Chad, I'd like more information on " + co + "."))
    co_h = escape(co)
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8",
                        "Cache-Control": "no-store"},
            "body": ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width, initial-scale=1">'
                     '<meta name="robots" content="noindex">'
                     "<title>" + co_h + "</title></head>"
                     '<body style="font-family:-apple-system,BlinkMacSystemFont,'
                     "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
                     'max-width:560px;margin:80px auto;padding:0 24px;text-align:center;">'
                     '<p style="font-size:16px;">Opening an email to Chad about '
                     + co_h + "&hellip; If it doesn&rsquo;t open, use the button below.</p>"
                     '<p><a href="' + escape(mailto) + '" style="display:inline-block;background:#3d5a73;'
                     'color:#ffffff;font-size:14px;font-weight:600;padding:10px 18px;border-radius:6px;'
                     'text-decoration:none;">Email Chad about ' + co_h + "</a></p>"
                     '<p style="font-size:12px;color:#6b7280;margin-top:32px;">'
                     "Chad Gracia &middot; Gracia Group &middot; Rainmaker Securities</p>"
                     "<script>try{navigator.sendBeacon(window.location.href);}catch(e){}"
                     "window.location.href = " + json.dumps(mailto) + ";</script>"
                     "</body></html>")}


def _daily_signup_confirm_page():
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8",
                        "Cache-Control": "no-store"},
            "body": ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width, initial-scale=1">'
                     '<meta name="robots" content="noindex">'
                     "<title>Daily Highlight</title></head>"
                     '<body style="font-family:-apple-system,BlinkMacSystemFont,'
                     "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
                     'max-width:560px;margin:80px auto;padding:0 24px;text-align:center;">'
                     '<h1 id="msg" style="font-size:22px;">Daily Highlight</h1>'
                     '<p id="sub" style="font-size:15px;color:#374151;">One trade that stands out, in your inbox each day. '
                     "Confirm below to start &mdash; stop any time.</p>"
                     '<p><button type="button" id="go" style="background:#3d5a73;color:#ffffff;font-size:15px;'
                     'font-weight:600;padding:12px 24px;border:none;border-radius:6px;cursor:pointer;'
                     'font-family:inherit;">Yes, send me the Daily Highlight</button></p>'
                     '<p style="color:#6b7280;font-size:14px;">Chad Gracia &middot; Gracia Group '
                     "&middot; Rainmaker Securities</p>"
                     "<noscript>Please reply to any of our emails and we&rsquo;ll update your subscription.</noscript>"
                     '<script>document.getElementById("go").addEventListener("click",function(){'
                     'var b=document.getElementById("go");b.disabled=true;b.textContent="One moment\\u2026";'
                     'fetch(window.location.href,{method:"POST"})'
                     ".then(function(r){return r.json();})"
                     '.then(function(j){document.getElementById("msg").innerHTML=j.message||"Done.";'
                     'document.getElementById("sub").style.display="none";b.style.display="none";})'
                     '.catch(function(){document.getElementById("msg").innerHTML='
                     '"Something went wrong &mdash; please reply to any of our emails.";b.style.display="none";});'
                     "});</script>"
                     "</body></html>")}


def _daily_signup_page(message):
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8"},
            "body": ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width, initial-scale=1">'
                     "<title>Daily Highlight</title></head>"
                     '<body style="font-family:-apple-system,BlinkMacSystemFont,'
                     "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;"
                     'max-width:560px;margin:80px auto;padding:0 24px;text-align:center;">'
                     '<h1 style="font-size:22px;">' + message + "</h1>"
                     '<p style="color:#6b7280;font-size:14px;">Chad Gracia &middot; Gracia Group '
                     "&middot; Rainmaker Securities</p></body></html>")}


def _handle_daily_signup(params, method="GET", meta=None):
    pid_raw = str(params.get("pid") or "").strip()
    token = str(params.get("t") or "").strip()
    unsub = str(params.get("off") or "").strip() == "1"
    if not pid_raw.isdigit():
        return {"statusCode": 400, "body": "Bad link"}
    if not hmac.compare_digest(token, _mailer_token(pid_raw, "daily")):
        return {"statusCode": 403, "body": "Invalid link"}
    pid = int(pid_raw)
    if method != "POST":
        return _daily_signup_confirm_page()
    try:
        _s3c = boto3.client("s3", region_name=S3_REGION)
        if _classify_click(_s3c, meta, pid) != "human":
            return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                    "body": json.dumps({"ok": True, "message": "Thanks &mdash; you&rsquo;re all set."})}
        jwt = get_jwt()
        cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
        person = cur["data"] if cur.get("status") == 200 and isinstance(cur.get("data"), dict) else {}
        who = _person_full_name(person) or "Person " + str(pid)
        who_email = _person_email(person) or ""
        current = _cf_option_id(person, CF_PERSON_DAILY_MAILER)
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if unsub:
            if current == DAILY_MAILER_HOLD:
                action = "unsubscribe requested while on Hold — left as Hold"
            else:
                call_pipeline_api("PUT", f"/people/{pid}.json",
                                  {"person": {"custom_fields": {CF_PERSON_DAILY_MAILER: DAILY_MAILER_UNSUBSCRIBED}}},
                                  jwt=jwt)
                action = "unsubscribed"
            page = {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                    "body": json.dumps({"ok": True, "message": "You&rsquo;re unsubscribed from the Daily Highlight."})}
        else:
            if current == DAILY_MAILER_HOLD:
                action = "signup while on Hold — left as Hold"
            else:
                call_pipeline_api("PUT", f"/people/{pid}.json",
                                  {"person": {"custom_fields": {CF_PERSON_DAILY_MAILER: DAILY_MAILER_SUBSCRIBED}}},
                                  jwt=jwt)
                action = "subscribed"
            page = {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                    "body": json.dumps({"ok": True, "message": "You&rsquo;re in &mdash; the Daily Highlight starts with the next issue."})}
        call_pipeline_api("POST", "/notes.json",
                          {"note": {"content": "Daily Highlight " + action + " via email link " + today,
                                    "note_category_id": 69759, "person_id": pid}},
                          jwt=jwt)
        boto3.client("ses", region_name=SES_REGION).send_email(
            Source=FROM_ADDR,
            Destination={"ToAddresses": TO_ADDRS},
            Message={"Subject": {"Data": "Daily Highlight: " + who + " " + action, "Charset": "UTF-8"},
                     "Body": {"Text": {"Data": who + " (" + who_email + ") " + action
                                       + ".\n\nPerson: https://app.pipelinecrm.com/people/" + str(pid) + "\n",
                                       "Charset": "UTF-8"}}},
        )
        return page
    except Exception as e:
        print(f"daily signup failed pid={pid_raw}: {e}")
        return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "message": "Something went wrong &mdash; please reply to any of our emails and we&rsquo;ll sort it."})}


def _mailer_click_url_co(person_id, co_name):
    return (
        MAILER_BASE_URL
        + "?view=click&pid=" + str(person_id)
        + "&co=" + urllib.parse.quote(str(co_name))
        + "&t=" + _mailer_token(person_id, "c:" + str(co_name))
    )


def _click_co_key(name):
    return _norm_company(_co_lookup_name(name)).rstrip("$#")


def _click_seller_reason(s3, person, co_name):
    """Why a mailer click by this person is a seller checking prices, or "" when it may
    count as buyer interest (Chad, Dec 28 2026). In order:
      - a Buy deal of their own in this company -> "" (a real buyer, whatever else they sell)
      - they sell this company: Sell Interest, their own Sell deal (any stage), or a
        colleague's live Sell deal
      - they only sell: IQF "Unnecessary", or Sell deals with no Buy deal and no Buy
        Interest anywhere
    deals.json unreadable -> a reason too: never record an interest that wasn't checked."""
    pid = _normalize_id((person or {}).get("id"))
    target = _click_co_key(co_name)
    try:
        live = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
        sec_ids = json.loads(s3.get_object(Bucket="pipeline-token", Key="agent-data.json")["Body"].read()
                             ).get("security_ids", {}) or {}
    except Exception as e:
        print(f"click seller check failed pid={pid}: {e}")
        return "could not check whether they are a seller"
    sell_ids = {int(v["s"]) for k, v in sec_ids.items()
                if isinstance(v, dict) and v.get("s") and _click_co_key(k) == target}
    sells_here, sells_any, buys_any = "", False, False
    if sell_ids & _cf_option_ids(person, CF_PERSON_SELL_INTERESTS):
        sells_here = "has a Sell Interest in " + co_name
    for deals, is_live in ((live, True), (_load_closed_deals(s3) or [], False)):
        for d in deals:
            side = _deal_side(d)
            if side is None:
                continue
            mine = pid is not None and _deal_primary_id(d) == pid
            here = _click_co_key(_company_name(d)) == target
            if side == "BUY":
                if mine and here:
                    return ""
                buys_any = buys_any or mine
                continue
            sells_any = sells_any or mine
            if here and not sells_here:
                if mine:
                    sells_here = "has their own Sell deal in " + co_name
                elif is_live and _sell_deal_role(d, person) == " (s)":
                    sells_here = "their firm has a live Sell deal in " + co_name
    if sells_here:
        return sells_here
    if _cf_option_id(person, CF_IQF) == OPT_IQF_UNNECESSARY:
        return "seller only (IQF Unnecessary)"
    if sells_any and not buys_any and not _cf_option_ids(person, CF_PERSON_BUY_INTERESTS):
        return "seller only (Sell deals, no buying history)"
    return ""


def _handle_mailer_click_co(params, method="GET", meta=None):
    pid_raw = str(params.get("pid") or "").strip()
    co_name = str(params.get("co") or "").strip()
    token = str(params.get("t") or "").strip()
    if not (pid_raw.isdigit() and co_name):
        return {"statusCode": 400, "body": "Bad link"}
    if not hmac.compare_digest(token, _mailer_token(pid_raw, "c:" + co_name)):
        return {"statusCode": 403, "body": "Invalid link"}
    pid = int(pid_raw)
    email_mode = str(params.get("m") or "").strip() == "1"
    blocked = _is_no_solicit(co_name)
    # &w=1: the company's website. Counts as interest, like the &m=1 info request.
    website = CO_WEBSITES.get(_norm_company(co_name), "") if str(params.get("w") or "").strip() == "1" else ""
    if method != "POST":
        if blocked:
            return _click_no_solicit_page()
        if website:
            return _click_interstitial(website, co_name)
        if _pd_gated(pid):
            return _click_interstitial(_pd_desk_url(pid))
        if email_mode:
            return _click_email_page(co_name)
        return _click_interstitial(
            "https://7u6sphgup5gjuywcvpuwzhruiq0asgdz.lambda-url.us-east-1.on.aws/"
            "?name=" + urllib.parse.quote(co_name) + "&side=sell")
    redirect = {"statusCode": 200,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": True})}
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        cls = _classify_click(s3, meta, pid)
        if blocked:
            return redirect
        gated = _pd_gated(pid)
        if gated:
            redirect = {"statusCode": 302, "headers": {"Location": _pd_desk_url(pid)}, "body": ""}
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        jwt = get_jwt()
        cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
        read_ok = cur.get("status") == 200 and isinstance(cur.get("data"), dict)
        person = cur["data"] if read_ok else {}
        intermediary = _cf_option_id(person, CF_TRANSACTOR_TYPE) in PD_INTERMEDIARY_TT
        who = _person_full_name(person) or "Person " + str(pid)
        who_email = _person_email(person) or ""
        interest_status = "note only"
        pd_resp = _cf_option_id(person, CF_PARTNER_DESK_RESPONSE)
        seller_reason = ""
        if cls == "human" and not read_ok:
            interest_status = "Buy Interest NOT added — person record could not be read"
        elif cls == "human" and intermediary:
            interest_status = "Buy Interest NOT added — intermediary"
        elif cls == "human" and pd_resp in REFERRAL_LOCKED:
            interest_status = "Buy Interest NOT added — referral-locked account"
        elif cls == "human" and not (email_mode or website):
            # The weekly's company link is "N Buyers - Make an offer": a seller's button.
            interest_status = "Buy Interest NOT added — \"Make an offer\" is the sellers' button, so they may have shares to sell"
        elif cls == "human" and (seller_reason := _click_seller_reason(s3, person, co_name)):
            interest_status = "Buy Interest NOT added — seller checking prices: " + seller_reason
        elif cls == "human":
            agent_obj = s3.get_object(Bucket="pipeline-token", Key="agent-data.json")
            agent_data = json.loads(agent_obj["Body"].read())
            sec_ids = agent_data.get("security_ids", {}) or {}
            entry = next((v.get("b") for k, v in sec_ids.items()
                          if isinstance(v, dict) and k.strip().lower() == _co_lookup_name(co_name).strip().lower()
                          and v.get("b")), None)
            if not entry:
                # Stale lookup file — refresh Buy Interest entries from the live field API
                try:
                    labels_res = call_pipeline_api(
                        "GET", "/admin/custom_field_labels.json?conditions[entity_type]=person",
                        jwt=jwt)
                    body_l = labels_res.get("data") or {}
                    labels = (body_l.get("custom_field_labels") or body_l.get("entries")
                              or body_l.get("data") or []) if isinstance(body_l, dict) else body_l
                    for label in labels:
                        if isinstance(label, dict) and label.get("id") == 3322093:
                            for ent in (label.get("custom_field_label_dropdown_entries") or []):
                                nm, eid = ent.get("name"), ent.get("id")
                                if nm and eid:
                                    sec_ids.setdefault(nm, {"h": None, "b": None, "s": None})["b"] = int(eid)
                            break
                    agent_data["security_ids"] = sec_ids
                    try:
                        s3.put_object(Bucket="pipeline-token", Key="agent-data.json",
                                      ContentType="application/json",
                                      Body=json.dumps(agent_data).encode("utf-8"))
                    except Exception as we:
                        print(f"agent-data write-back failed (non-fatal): {we}")
                    entry = next((v.get("b") for k, v in sec_ids.items()
                                  if isinstance(v, dict) and k.strip().lower() == _co_lookup_name(co_name).strip().lower()
                                  and v.get("b")), None)
                except Exception as re:
                    print(f"security_ids refresh failed: {re}")
            if entry:
                existing = _cf_option_ids(person, CF_PERSON_BUY_INTERESTS)
                if int(entry) in existing:
                    interest_status = "Buy Interest already on file"
                else:
                    new_ids = sorted(existing | {int(entry)})
                    res = call_pipeline_api("PUT", f"/people/{pid}.json",
                                            {"person": {"custom_fields": {CF_PERSON_BUY_INTERESTS: new_ids}}},
                                            jwt=jwt)
                    interest_status = ("Buy Interest added" if res.get("status") == 200
                                       else f"Buy Interest write FAILED ({res.get('status')})")
            else:
                interest_status = "Buy Interest NOT added — no security entry for '" + co_name + "' in agent-data.json"
        if WRITE_CLICK_NOTES:
            call_pipeline_api("POST", "/notes.json",
                              {"note": {"content": (("Clicked " + co_name + " website link in Chad's letter ")
                                                    if website else
                                                    ("Requested info on " + co_name + " via news mailer ")
                                                    if email_mode else
                                                    ("Clicked " + co_name + " buy order via weekly newsletter "))
                                        + today + " — " + interest_status
                                        + (" (automated scan — not counted)" if cls != "human" else ""),
                                        "note_category_id": 69759,
                                        "person_id": pid}},
                              jwt=jwt)
        if cls == "human":
            alert = (who + " (" + who_email + ") "
                     + ("clicked the " + co_name + " website link in your letter.\n\n" if website
                        else "requested info on " + co_name + " via the news mailer.\n\n" if email_mode
                        else "pressed \"Make an offer\" on " + co_name + " in the weekly mailer.\n\n")
                     + interest_status + "\n\n"
                     + ("→ sent to Partner Desk\n\n" if gated else "")
                     + "Person: https://app.pipelinecrm.com/people/" + str(pid) + "\n")
            boto3.client("ses", region_name=SES_REGION).send_email(
                Source=FROM_ADDR,
                Destination={"ToAddresses": TO_ADDRS},
                Message={"Subject": {"Data": ("[Intermediary] " if intermediary else "[Seller] " if seller_reason else "")
                                     + (("Letter click: " + who + " — " + co_name + " (website)") if website
                                        else ("Info request: " + who + " — " + co_name) if email_mode
                                        else ("Mailer click: " + who + " — " + co_name + " (make an offer)")),
                                     "Charset": "UTF-8"},
                         "Body": {"Text": {"Data": alert, "Charset": "UTF-8"}}},
            )
    except Exception as e:
        print(f"mailer co click failed pid={pid_raw} co={co_name}: {e}")
    return redirect


def _handle_mailer_click(params, method="GET", meta=None):
    pid_raw = str(params.get("pid") or "").strip()
    did_raw = str(params.get("did") or "").strip()
    token = str(params.get("t") or "").strip()
    if not (pid_raw.isdigit() and did_raw.isdigit()):
        return {"statusCode": 400, "body": "Bad link"}
    if not hmac.compare_digest(token, _mailer_token(pid_raw, did_raw)):
        return {"statusCode": 403, "body": "Invalid link"}
    pid = int(pid_raw)
    did = int(did_raw)
    if method != "POST":
        dest = "https://trades.graciagroup.com/deal/" + str(did)
        try:
            s3 = boto3.client("s3", region_name=S3_REGION)
            deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
            deal = next((d for d in deals if _normalize_id(d.get("id")) == did), None)
            if deal and _is_no_solicit(_company_name(deal) or _deal_title(deal)):
                return _click_no_solicit_page()
            if deal and _deal_side(deal) == "BUY":
                co_name = _company_name(deal) or _deal_title(deal)
                dest = ("https://7u6sphgup5gjuywcvpuwzhruiq0asgdz.lambda-url.us-east-1.on.aws/"
                        "?name=" + urllib.parse.quote(co_name) + "&side=sell")
                if _pd_gated(pid):
                    dest = _pd_desk_url(pid)
        except Exception as e:
            print(f"mailer click interstitial dest failed did={did}: {e}")
        if dest.startswith(TRADES_DEAL_PREFIX):
            try:
                dest += ("&" if "?" in dest else "?") + "gp=" + _pd_handoff(pid)
            except Exception as e:
                print(f"mailer click gp handoff failed pid={pid}: {e}")
        return _click_interstitial(dest)
    redirect = {"statusCode": 200,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": True})}
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        cls = _classify_click(s3, meta, pid, did=did)
        deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
        deal = next((d for d in deals if _normalize_id(d.get("id")) == did), None)
        if not deal:
            return redirect
        side = _deal_side(deal)
        cid = _normalize_id(_company_id(deal))
        if side not in ("SELL", "BUY") or cid is None:
            return redirect
        co_name = _company_name(deal) or _deal_title(deal)
        if _is_no_solicit(co_name):
            return redirect
        gated = side == "BUY" and _pd_gated(pid)
        if gated:
            redirect = {"statusCode": 302, "headers": {"Location": _pd_desk_url(pid)}, "body": ""}
        elif side == "BUY":
            redirect = {"statusCode": 302,
                        "headers": {"Location": "https://7u6sphgup5gjuywcvpuwzhruiq0asgdz.lambda-url.us-east-1.on.aws/"
                                    "?name=" + urllib.parse.quote(co_name) + "&side=sell"},
                        "body": ""}
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        jwt = get_jwt()
        cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
        read_ok = cur.get("status") == 200 and isinstance(cur.get("data"), dict)
        person = cur["data"] if read_ok else {}
        intermediary = _cf_option_id(person, CF_TRANSACTOR_TYPE) in PD_INTERMEDIARY_TT
        who = (_person_full_name(person) or "Person " + str(pid))
        who_email = _person_email(person) or ""
        interest_status = "note only"
        pd_resp = _cf_option_id(person, CF_PARTNER_DESK_RESPONSE)
        seller_reason = ""
        if side == "SELL" and cls == "human" and not read_ok:
            interest_status = "Buy Interest NOT added — person record could not be read"
        elif side == "SELL" and cls == "human" and intermediary:
            interest_status = "Buy Interest NOT added — intermediary"
        elif side == "SELL" and cls == "human" and pd_resp in REFERRAL_LOCKED:
            interest_status = "Buy Interest NOT added — referral-locked account"
        elif side == "SELL" and cls == "human" and (seller_reason := _click_seller_reason(s3, person, co_name)):
            interest_status = "Buy Interest NOT added — seller checking prices: " + seller_reason
        elif side == "SELL" and cls == "human":
            agent_obj = s3.get_object(Bucket="pipeline-token", Key="agent-data.json")
            agent_data = json.loads(agent_obj["Body"].read())
            sec_ids = agent_data.get("security_ids", {}) or {}
            entry = next((v.get("b") for k, v in sec_ids.items()
                          if isinstance(v, dict) and k.strip().lower() == _co_lookup_name(co_name).strip().lower()
                          and v.get("b")), None)
            if not entry:
                # Stale lookup file — refresh Buy Interest entries from the live field API
                try:
                    labels_res = call_pipeline_api(
                        "GET", "/admin/custom_field_labels.json?conditions[entity_type]=person",
                        jwt=jwt)
                    body_l = labels_res.get("data") or {}
                    labels = (body_l.get("custom_field_labels") or body_l.get("entries")
                              or body_l.get("data") or []) if isinstance(body_l, dict) else body_l
                    for label in labels:
                        if isinstance(label, dict) and label.get("id") == 3322093:
                            for ent in (label.get("custom_field_label_dropdown_entries") or []):
                                nm, eid = ent.get("name"), ent.get("id")
                                if nm and eid:
                                    sec_ids.setdefault(nm, {"h": None, "b": None, "s": None})["b"] = int(eid)
                            break
                    agent_data["security_ids"] = sec_ids
                    try:
                        s3.put_object(Bucket="pipeline-token", Key="agent-data.json",
                                      ContentType="application/json",
                                      Body=json.dumps(agent_data).encode("utf-8"))
                    except Exception as we:
                        print(f"agent-data write-back failed (non-fatal): {we}")
                    entry = next((v.get("b") for k, v in sec_ids.items()
                                  if isinstance(v, dict) and k.strip().lower() == _co_lookup_name(co_name).strip().lower()
                                  and v.get("b")), None)
                except Exception as re:
                    print(f"security_ids refresh failed: {re}")
            if entry:
                existing = _cf_option_ids(person, CF_PERSON_BUY_INTERESTS)
                if int(entry) in existing:
                    interest_status = "Buy Interest already on file"
                else:
                    new_ids = sorted(existing | {int(entry)})
                    res = call_pipeline_api("PUT", f"/people/{pid}.json",
                                            {"person": {"custom_fields": {CF_PERSON_BUY_INTERESTS: new_ids}}},
                                            jwt=jwt)
                    interest_status = ("Buy Interest added" if res.get("status") == 200
                                       else f"Buy Interest write FAILED ({res.get('status')})")
            else:
                interest_status = "Buy Interest NOT added — no security entry for '" + co_name + "' in agent-data.json"
        src_label = "news mailer" if str(params.get("src") or "") == "news" else "weekly newsletter"
        note = ("Clicked " + co_name + " " + side.lower() + " order via " + src_label + " "
                + today + " — " + interest_status
                + (" (automated scan — not counted)" if cls != "human" else ""))
        if WRITE_CLICK_NOTES:
            call_pipeline_api("POST", "/notes.json",
                              {"note": {"content": note, "note_category_id": 69759,
                                        "person_id": pid, "company_id": cid, "deal_id": did}},
                              jwt=jwt)
        if cls == "human":
            alert = (who + " (" + who_email + ") clicked " + co_name + " " + side.lower()
                     + " order in the weekly mailer.\n\n" + interest_status + "\n\n"
                     + ("→ sent to Partner Desk\n\n" if gated else "")
                     + "Person: https://app.pipelinecrm.com/people/" + str(pid) + "\n"
                     + "Deal: https://app.pipelinecrm.com/deals/" + str(did) + "\n")
            boto3.client("ses", region_name=SES_REGION).send_email(
                Source=FROM_ADDR,
                Destination={"ToAddresses": TO_ADDRS},
                Message={"Subject": {"Data": ("[Intermediary] " if intermediary else "[Seller] " if seller_reason else "") + "Mailer click: " + who + " — " + co_name + " (" + side.lower() + ")", "Charset": "UTF-8"},
                         "Body": {"Text": {"Data": alert, "Charset": "UTF-8"}}},
            )
    except Exception as e:
        print(f"mailer click write failed pid={pid} did={did}: {e}")
    return redirect


CF_DEAL_AGENT_AGREEMENT = "custom_label_3714334"
AGENT_AGREEMENT_SELLSIDE = 6354277


def _mailer_buy_co_column(title, companies, selected):
    out = ['<div style="flex:1;min-width:280px;">'
           '<h3 style="font-size:14px;margin:0 0 8px 0;">' + escape(title) + "</h3>"]
    selected_lc = {str(x).lower() for x in selected}
    for name, n in companies:
        val = "c:" + name
        checked = " checked" if val.lower() in selected_lc else ""
        out.append(
            '<label style="display:block;padding:4px 0;font-size:13px;">'
            '<input type="checkbox" name="deal" value="' + escape(val, quote=True) + '"' + checked + "> "
            + escape(name) + ' <span style="color:#9ca3af;">(' + str(n) + " bid"
            + ("" if n == 1 else "s") + ")</span></label>"
        )
    out.append("</div>")
    return "".join(out)


def _mailer_bid_column(bids, selected):
    """Composer list of live bids. The buyer's name shows here only, never in the email."""
    out = ['<div style="flex:1;min-width:280px;">'
           '<h3 style="font-size:14px;margin:0 0 8px 0;">Live bids (' + str(len(bids)) + ")</h3>"
           '<p style="font-size:12px;color:#6b7280;margin:0 0 6px 0;">Buy orders confirmed or added in the last '
           + str(BID_FRESH_DAYS) + " days. Buyers see price, size and structure. The name in brackets is only for you.</p>"]
    for d in bids:
        did = str(d.get("id"))
        pc = _primary_contact(d)
        who = " ".join(x for x in (pc.get("first_name"), pc.get("last_name")) if x).strip()
        when = _bid_date(d)
        out.append(
            '<label style="display:block;padding:4px 0;font-size:13px;">'
            '<input type="checkbox" name="deal" value="' + did + '"' + (" checked" if did in selected else "") + "> "
            + '<a href="https://app.pipelinecrm.com/deals/' + did
            + '" target="_blank" style="color:#1f2937;text-decoration:none;border-bottom:1px dotted #9ca3af;">'
            + escape(_company_name(d) or _deal_title(d)) + "</a>"
            + (' <span style="color:#9ca3af;">(' + escape(who) + ")</span>" if who else "")
            + " &middot; " + escape(_bid_price_text(d)) + " &middot; " + escape(_mailer_size(d))
            + ' <span style="color:#9ca3af;">' + (when.strftime("%b ") + str(when.day) if when else "") + "</span></label>"
        )
    out.append("</div>")
    return "".join(out)


def _mailer_seller_firms(deals):
    pids = {_normalize_id(d.get("primary_contact_id")) for d in deals}
    pids.discard(None)
    firms = {}

    def _one(pid):
        try:
            r = call_pipeline_api("GET", f"/people/{pid}.json", jwt=get_jwt())
            if r.get("status") == 200 and isinstance(r.get("data"), dict):
                return pid, (r["data"].get("company_name") or "").strip()
        except Exception:
            pass
        return pid, ""

    if pids:
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=10) as ex:
            for pid, firm in ex.map(_one, pids):
                if firm:
                    firms[pid] = firm
    return firms


def _mailer_composer_column(title, rows, selected, firms=None):
    out = ['<div style="flex:1;min-width:280px;">'
           '<h3 style="font-size:14px;margin:0 0 8px 0;">' + escape(title) + "</h3>"]
    for d in rows:
        did = str(d.get("id"))
        checked = " checked" if did in selected else ""
        co = _company_name(d) or _deal_title(d)
        firm = (firms or {}).get(_normalize_id(d.get("primary_contact_id")), "")
        if not firm:
            pc = _primary_contact(d)
            firm = " ".join(x for x in (pc.get("first_name"), pc.get("last_name")) if x).strip()
        extra = (' <span style="color:#9ca3af;">(' + escape(firm) + ")</span>"
                 if firm else "")
        ssa = ('<span title="Sell-side agreement in place" '
               'style="color:#1f7a4d;font-weight:700;"> &#9679;</span>'
               if _cf_option_id(d, CF_DEAL_AGENT_AGREEMENT) == AGENT_AGREEMENT_SELLSIDE else "")
        out.append(
            '<label style="display:block;padding:4px 0;font-size:13px;">'
            '<input type="checkbox" name="deal" value="' + did + '"' + checked + "> "
            + '<a href="https://app.pipelinecrm.com/deals/' + did
            + '" target="_blank" style="color:#1f2937;text-decoration:none;border-bottom:1px dotted #9ca3af;">'
            + escape(co) + "</a>" + extra + ssa + " &middot; "
            + escape(_deal_structure_label(d) or "—") + " &middot; "
            + escape(_mailer_size(d)) + " &middot; "
            + escape(_fmt_price(_cf_number(d, CF_GROSS)) or "—")
            + "</label>"
        )
    out.append("</div>")
    return "".join(out)


MAILER_COMPOSER_SCRIPT = """
<script>
(function () {
  var btn = document.getElementById('save-sel');
  if (!btn) return;
  var tst = document.getElementById('test-send');
  if (tst) tst.addEventListener('click', function () {
    tst.disabled = true; tst.textContent = 'Sending…';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action: 'mailer_test', subject: (document.getElementById('send-subject').value || '').trim(), note: (document.getElementById('send-note') || {}).value || ''})
    }).then(function (r) { return r.json(); }).then(function (j) {
      tst.textContent = j.ok ? 'Test sent ✓' : 'Failed — try again';
      tst.disabled = false;
    }).catch(function () { tst.textContent = 'Failed — try again'; tst.disabled = false; });
  });
  function bulkPrecheck(payload, done) {
    var fallback = 'Could not check for recent duplicates.';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    }).then(function (r) { return r.json(); }).then(function (j) {
      if (!j || !j.ok) { done(fallback); return; }
      var n = function (x) { return Number(x || 0).toLocaleString('en-US'); };
      done(n(j.total) + ' on the list. ' + n(j.skipped_recent) + ' received this subject in the last ' + (j.days || 3) + ' days and will be skipped. '
        + n(j.will_send) + ' will be emailed now.');
    }).catch(function () { done(fallback); });
  }
  var snd = document.getElementById('send-all');
  if (snd) snd.addEventListener('click', function () {
    var subj = (document.getElementById('send-subject').value || '').trim();
    var sid = (new URLSearchParams(window.location.search).get('search') || '').trim();
    if (!/^[0-9]+$/.test(sid)) sid = '';
    if (!subj) { alert('Enter a subject line first.'); return; }
    var lim = (document.getElementById('send-limit').value || '').trim();
    if (lim && !/^[0-9]+$/.test(lim)) { alert('Limit must be a whole number, or blank for all.'); return; }
    snd.disabled = true; snd.textContent = 'Checking…';
    bulkPrecheck({action: 'mailer_send_precheck', subject: subj, search_id: sid, limit: lim}, function (line) {
    var ok = prompt('This emails ' + (lim ? 'the FIRST ' + lim + ' people of ' : '') + (sid ? 'saved search ' + sid : 'the entire Weekly Mailer Leads list') + '.\\n' + line + '\\nType SEND to confirm.');
    if (ok !== 'SEND') { snd.textContent = 'Cancelled: type SEND in capitals to send'; snd.disabled = false; return; }
    snd.disabled = true; snd.textContent = 'Sending… (takes a few minutes)';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action: 'mailer_send', subject: subj, search_id: sid, limit: lim, note: (document.getElementById('send-note') || {}).value || ''})
    }).then(function (r) {
      return r.json().then(function (j) { j._status = r.status; return j; });
    }).then(function (j) {
      snd.textContent = j.ok ? ('Sent to ' + j.sent + ' ✓')
        : (j._status === 409 ? j.error : ('Failed: ' + (j.error || 'try again')));
      snd.disabled = false;
    }).catch(function () {
      snd.textContent = 'Connection lost — the send may still be running. Check your send report email before doing anything.';
    });
    });
  });
  var clr = document.getElementById('clear-sel');
  if (clr) clr.addEventListener('click', function () {
    document.querySelectorAll('input[name=deal]').forEach(function (c) { c.checked = false; });
    btn.click();
  });
  btn.addEventListener('click', function () {
    var ids = [];
    document.querySelectorAll('input[name=deal]:checked').forEach(function (c) { ids.push(c.value); });
    btn.textContent = 'Saving...';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action: 'mailer_select', deal_ids: ids})
    }).then(function (r) { return r.json(); })
      .then(function () { window.location.reload(); })
      .catch(function () { btn.textContent = 'Save failed'; });
  });
})();
</script>
"""

NEWS_MAILER_KEY = "news-mailer.json"

NEWS_MAILER_DEFAULT = {
    "intro": "Twelve opportunities worth a look this week, each with a recent news item and a live sell order in our book. Click any company for full details. If you are looking for something that isn't listed, just let me know.",
    "items": [
        {"company": "1X", "headline": "OpenAI- and Nvidia-backed humanoid robots, now in production", "deal_id": 54630298,
         "paras": ["1X's NEO home robot took 10,000 pre-orders in five days and entered full-scale production this spring at its Hayward, California factory.",
                   "Catalyst: Reportedly in talks to raise up to $1B at a $10B+ valuation, with first customer deliveries targeted before end of 2026."],
         "sources": "Forbes 4/30/26 and 6/4/26; Sifted"},
        {"company": "Aalo Atomics", "headline": "modular nuclear reactors purpose-built for AI data centers", "deal_id": 55461671,
         "paras": ["Aalo Atomics builds mass-manufactured, sodium-cooled nuclear plants designed to sit onsite next to data centers, backed by Valor Equity Partners, Hitachi Ventures, and NRG Energy with over $136M raised to date.",
                   "Recent news: On July 4 its Aalo-X test reactor achieved criticality at Idaho National Laboratory — the first self-sustaining chain reaction — meeting the Department of Energy's Reactor Pilot Program deadline and using the same full-scale core components as its commercial reactors."],
         "sources": "BusinessWire 7/6/26; Power Magazine"},
        {"company": "Blackbox AI", "headline": "the inference layer behind 300+ AI models", "deal_id": 55411922,
         "paras": ["Blackbox AI (blackbox.ai) is a San Francisco-based AI infrastructure company whose platform routes 300+ open and closed models through a single encrypted endpoint, alongside its widely used AI coding tools.",
                   "Recent news: The company is a Microsoft AI partner for enterprise deployments on Azure, and in July 2026 was independently verified by Artificial Analysis as the #1 provider of Nvidia's Nemotron 3 Ultra model — 30% faster than the next provider at 2.7x lower cost."],
         "sources": ""},
        {"company": "D-Orbit", "headline": "Europe's space logistics leader", "deal_id": 55447563,
         "paras": ["D-Orbit is the European leader in space logistics and orbital transportation, with 24 completed missions and 250+ payloads deployed for customers including ESA, Airbus, Lockheed Martin, Eutelsat, and Planet.",
                   "Recent news: The company closed a $53M Series D in January led by Azimut Group to fund acquisitions and expand its in-space computing infrastructure, and holds a €119M ESA contract (RISE) for Europe's first commercial in-orbit servicing mission."],
         "sources": "SatNews 1/22/26; ESA/Eutelsat RISE announcements"},
        {"company": "Erebor", "headline": "Palmer Luckey's bank, reportedly raising at $8B+", "deal_id": 55444851,
         "paras": ["Erebor is the national-chartered digital bank founded by Palmer Luckey with backing from Peter Thiel and Joe Lonsdale, serving crypto, AI, defense, and hard-tech companies.",
                   "Catalyst: Per the Financial Times, Erebor is in advanced talks to raise ~$1.5B at an $8B+ pre-money valuation — roughly double its December mark — with deposits up from $1.1B in March to $4.6B by end of July and annualized recurring revenue past $100M."],
         "sources": "FT via Axios/Bloomberg/Benzinga, 8/10/26"},
        {"company": "Helsing", "headline": "Europe's $18B defense AI champion", "deal_id": 55392730,
         "paras": ["Helsing is Europe's leading AI defense company, building strike drones, electronic warfare systems, and the AI backbone for Europe's next-generation fighter program.",
                   "Recent news: In July the company raised $1.8B at an $18B valuation — among the largest private defense raises in European history — and this month Japan's Ground Self-Defense Force began field-testing Helsing drones in a partnership brokered by Rakuten."],
         "sources": "CNBC 7/13/26; Bloomberg/Japan Times 8/17/26"},
        {"company": "OpenEvidence", "headline": "the \"ChatGPT for doctors,\" at its $12B round valuation", "deal_id": 55411913,
         "paras": ["We have an allocation in OpenEvidence priced at its last round ($12B, January, led by Thrive and DST).",
                   "Since that round: reported annualized revenue has roughly tripled to ~$300M. OpenEvidence is the most widely used AI platform among US physicians — a citation-linked medical search engine reportedly used by over 40% of American doctors.",
                   "Background (CNBC): https://www.cnbc.com/2026/01/21/openevidence-chatgpt-for-doctors-doubles-valuation-to-12-billion.html"],
         "sources": "CNBC, STAT, Crunchbase 1/21/26"},
        {"company": "Panthalassa", "headline": "wave-powered energy for AI compute", "deal_id": 55407726,
         "paras": ["Panthalassa builds ocean-based energy platforms that generate clean power offshore at scale, targeting the exploding energy demand from AI compute.",
                   "Catalyst: Reportedly targeting a $225M raise at a ~$2B valuation, and Korean tech giant Naver was reported this month as a backer."],
         "sources": "Biztoc/Naver 8/13/26"},
        {"company": "Redwood Materials", "headline": "JB Straubel's battery platform rides the AI power boom", "deal_id": 55404686,
         "paras": ["Redwood Materials, founded by Tesla co-founder JB Straubel, runs a closed-loop battery recycling and materials platform recovering lithium, cobalt, and nickel at scale.",
                   "Recent news: Its new energy-storage unit has become the company's fastest-growing business on AI data center demand, with a GM full-battery-lifecycle partnership signed in June and a $425M Series E (with Google participating) closed in January at a $6B+ valuation."],
         "sources": "TechCrunch 2/19/26; Sacra; Redwood/GM 6/9/26"},
        {"company": "Senra Systems", "headline": "automating the wire harness industry", "deal_id": 55411921,
         "paras": ["Senra Systems is modernizing wire harness manufacturing — a critical, largely manual supply-chain chokepoint for aerospace and defense hardware.",
                   "Catalyst: Closed a $65M round in July 2026."],
         "sources": ""},
        {"company": "Together AI", "headline": "the AI \"neocloud\" for open-source models, at its $8.3B round price", "deal_id": 55207276,
         "paras": ["Together AI lets enterprises run open-source models like DeepSeek and Kimi at a fraction of the cost of closed systems, with annual bookings past $1.15B.",
                   "Recent news: In July the company raised an $800M Series C at an $8.3B post-money valuation led by Aramco Ventures, with Nvidia, Vista, and General Catalyst participating — up from $3.3B sixteen months earlier."],
         "sources": "TechCrunch, BusinessWire 7/1/26"},
        {"company": "Whoop", "headline": "the $10B wearable health platform on its way to an IPO", "deal_id": 55460150,
         "paras": ["Whoop makes the screenless fitness band and subscription health platform worn by elite athletes and 2.5M+ members, and was cash-flow positive in 2025 with subscriptions up 103%.",
                   "Recent news: In March the company raised $575M at a $10.1B valuation — nearly triple its 2021 mark — from Collaborative Fund, QIA, Mubadala, Abbott, and Mayo Clinic, and CEO Will Ahmed said it expects this to be its last private round before an IPO."],
         "sources": "Bloomberg, TechCrunch 3/31/26"},
    ],
}


def _load_news_mailer(s3):
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=NEWS_MAILER_KEY)
        data = json.loads(obj["Body"].read())
        if isinstance(data, dict) and isinstance(data.get("items"), list):
            return data
    except Exception:
        pass
    return NEWS_MAILER_DEFAULT


def _save_news_mailer(data):
    s3 = boto3.client("s3", region_name=S3_REGION)
    s3.put_object(Bucket=S3_BUCKET, Key=NEWS_MAILER_KEY,
                  Body=json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8"),
                  ContentType="application/json")


def _news_click_url(person_id, deal_id):
    return _mailer_click_url(person_id, deal_id) + "&src=news"


def _news_para_html(text):
    t = escape(str(text or ""))
    t = re.sub(r"(https?://[^\s<]+)",
               r'<a href="\1" style="color:#0563C1;">\1</a>', t)
    return '<p style="font-size:11pt;margin:0 0 1em 0;">' + t + "</p>"


def _news_item_no_solicit(it):
    return _is_no_solicit(it.get("company")) or _is_no_solicit(it.get("email_co"))


def _news_send_content(content):
    """Copy of the news content with no-solicit items removed; the saved file is untouched."""
    items = content.get("items") or []
    kept = [it for it in items if not _news_item_no_solicit(it)]
    return dict(content, items=kept), len(items) - len(kept)


def _news_visibility_blocks(s3, content):
    """[(deal_id, company, label)] for news items whose deal is Private or Interested-only.
    None if the visibility lookup failed (callers keep current behaviour)."""
    items = [it for it in (content.get("items") or [])
             if isinstance(it, dict) and str(it.get("deal_id") or "").strip()]
    if not items:
        return []
    try:
        deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
        vis = _visibility_map(deals, s3)
    except Exception as e:
        print(f"visibility: lookup failed; no visibility filtering: {type(e).__name__}")
        return None
    out = []
    for it in items:
        did = str(_normalize_id(str(it.get("deal_id")).strip()))
        v = vis.get(did, VIS_ALL)
        if v in VIS_NO_MAILER:
            out.append((did, str(it.get("company") or "").strip(), VIS_LABELS[v]))
    return out


def _news_visibility_warning(blocks):
    if not blocks:
        return ""
    return ("Not sendable to the list: "
            + "; ".join((co or "Deal") + " (deal " + did + ") is " + label for did, co, label in blocks)
            + ". Remove it from the news mailer before sending.")


LETTER_DEALS_MARKER = "[[deals]]"


def _letter_item_link(person_id, it):
    did = _normalize_id(it.get("deal_id"))
    if did:
        return _news_click_url(person_id, did)
    return (_mailer_click_url_co(person_id, str(it.get("email_co") or "").strip())
            + ("&w=1" if it.get("website") else "&m=1"))


def _letter_deals_box(person_id, items, title="", note=""):
    """The deals as one shaded box inside the letter, a row per "group" (in first-seen order).
    Single full-width table: a side column would be squeezed on phones."""
    groups = {}
    for it in items:
        groups.setdefault(str(it.get("group") or "").strip(), []).append(it)
    cell = "font-family:Aptos,Calibri,'Segoe UI',Helvetica,Arial,sans-serif;font-size:11pt;color:#000000;"
    rows = []
    if str(title or "").strip():
        rows.append('<p style="' + cell + 'font-weight:700;margin:0 0 8px 0;">' + escape(str(title).strip()) + "</p>")
    for name, its in groups.items():
        links = []
        for it in its:
            kind = str(it.get("headline") or "").strip()
            links.append('<a href="' + _letter_item_link(person_id, it).replace("&", "&amp;")
                         + '" style="color:#0563C1;">' + escape(str(it.get("company") or it.get("email_co") or ""))
                         + "</a>" + (' <span style="color:#555555;">(' + escape(kind) + ")</span>" if kind else ""))
        rows.append('<p style="' + cell + 'line-height:1.6;margin:0 0 8px 0;">'
                    + ("<b>" + escape(name) + ":</b> " if name else "") + ", ".join(links) + "</p>")
    if str(note or "").strip():
        rows.append('<p style="' + cell + 'margin:0;">' + escape(str(note).strip()) + "</p>")
    return ('<table role="presentation" cellpadding="0" cellspacing="0" width="100%" '
            'style="border-collapse:collapse;margin:0 0 16px 0;"><tr><td bgcolor="#f3f5f7" '
            'style="background:#f3f5f7;border-left:4px solid #1f3a52;padding:14px 18px;">'
            + "".join(rows) + "</td></tr></table>")


def _render_letter_email(first_name, person_id, content):
    """A plain personal letter ("letter": true in the news content): text, signature, then a
    short "Relevant Deals" list. Every link is tracked per reader; "website": true with an
    email_co opens the company's own site (CO_WEBSITES) and still counts as interest."""
    out = [
        '<div style="font-family:Aptos,Calibri,\'Segoe UI\',Helvetica,Arial,sans-serif;'
        'font-size:11pt;color:#000000;">',
        '<a href="' + MAILER_BASE_URL + '?view=click&pid=' + str(person_id)
        + '&hp=1&t=' + _mailer_token(person_id, "hp") + '" '
        'style="display:none;visibility:hidden;color:#ffffff;font-size:1px;">&#8203;</a>',
        '<p style="font-size:11pt;margin:0 0 1em 0;">'
        + ("Hello " + escape(first_name) + "," if first_name else "Hello,") + "</p>",
    ]
    items = content.get("items") or []
    boxed = False
    for chunk in re.split(r"\n\s*\n", str(content.get("intro") or "").replace("\r\n", "\n")):
        if chunk.strip() == LETTER_DEALS_MARKER:
            if items and not boxed:
                out.append(_letter_deals_box(person_id, items, content.get("box_title"), content.get("box_note")))
                boxed = True
        elif chunk.strip():
            out.append(_news_para_html(chunk.strip()).replace("\n", "<br>"))
    out.append('<p style="font-size:11pt;margin:0 0 1em 0;">Best wishes,<br><br>Chad Gracia<br>'
               "Registered Representative, Rainmaker Securities<br>"
               "WhatsApp: +1-917-549-8969</p>"
               '<p style="font-size:11pt;margin:0 0 1em 0;">Indications for Accredited Investors: '
               '<a href="https://trades.graciagroup.com/" style="color:#0563C1;">'
               "https://trades.graciagroup.com/</a></p>")
    if items and not boxed:
        out.append('<p style="font-size:11pt;font-weight:700;margin:24px 0 6px 0;">Relevant Deals</p>'
                   '<ul style="font-size:11pt;margin:0 0 1em 0;padding-left:20px;">')
        for it in items:
            co = str(it.get("company") or it.get("email_co") or "")
            link = _letter_item_link(person_id, it)
            kind = str(it.get("headline") or "").strip()
            out.append('<li style="margin:0 0 4px 0;"><a href="' + link.replace("&", "&amp;")
                       + '" style="color:#0563C1;">' + escape(co) + "</a>"
                       + (": " + escape(kind) if kind else "") + "</li>")
        out.append("</ul>")
    out.append(MAILER_DISCLOSURE_HTML)
    out.append(_weekly_unsub_footer_html(person_id))
    out.append("</div>")
    return "".join(out)


def _flyer_text(text):
    """Escaped text; **bold** is the only markup."""
    return re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", escape(str(text or "")))


def _render_flyer_email(first_name, person_id, content):
    """A one-company offer ("flyer": {...} in the news content): title, paragraphs, bulleted
    sections, a terms table, risks, one tracked deal button (items[0]), signature, sources."""
    fl = content["flyer"]
    p = '<p style="margin:0 0 14px 0;">'
    out = [
        '<div style="max-width:640px;font-family:Aptos,Calibri,\'Segoe UI\',Helvetica,Arial,sans-serif;'
        'font-size:15px;line-height:1.5;color:#000000;">',
        '<a href="' + MAILER_BASE_URL + '?view=click&pid=' + str(person_id)
        + '&hp=1&t=' + _mailer_token(person_id, "hp") + '" '
        'style="display:none;visibility:hidden;color:#ffffff;font-size:1px;">&#8203;</a>',
    ]

    def heading(text):
        return ('<p style="font-size:16px;font-weight:700;color:#1f3a52;margin:24px 0 8px 0;">'
                + _flyer_text(text) + "</p>")

    if fl.get("title"):
        out.append('<p style="font-size:24px;line-height:1.25;font-weight:700;color:#1f3a52;'
                   'margin:0 0 16px 0;">' + _flyer_text(fl["title"]) + "</p>")
    out.append(p + ("Hello " + escape(first_name) + "," if first_name else "Hello,") + "</p>")
    for para in fl.get("paragraphs") or []:
        out.append(p + _flyer_text(para) + "</p>")
    for sec in fl.get("sections") or []:
        out.append(heading(sec.get("heading")))
        out.append('<ul style="margin:0 0 14px 0;padding-left:20px;">'
                   + "".join('<li style="margin:0 0 6px 0;">' + _flyer_text(b) + "</li>"
                             for b in sec.get("bullets") or []) + "</ul>")
    if fl.get("terms"):
        cell = '<td style="padding:7px 14px;border-bottom:1px solid #dddddd;'
        out.append(heading("The terms"))
        out.append('<table role="presentation" cellpadding="0" cellspacing="0" style="width:100%;'
                   'border-collapse:collapse;border-top:1px solid #dddddd;margin:0 0 18px 0;font-size:15px;">'
                   + "".join("<tr>" + cell + 'color:#555555;width:110px;">' + _flyer_text(k) + "</td>"
                             + cell + 'font-weight:600;">' + _flyer_text(v) + "</td></tr>"
                             for k, v in fl["terms"]) + "</table>")
    if fl.get("risks"):
        out.append(p + "<b>Risks:</b> " + _flyer_text(fl["risks"]) + "</p>")
    did = _normalize_id(((content.get("items") or [{}])[0]).get("deal_id"))
    if did:
        out.append('<p style="margin:22px 0;"><a href="'
                   + _news_click_url(person_id, did).replace("&", "&amp;")
                   + '" style="display:inline-block;background:#1f3a52;color:#ffffff;font-weight:600;'
                   'padding:11px 22px;border-radius:6px;text-decoration:none;">'
                   + escape(str(fl.get("button") or "See the deal")) + "</a></p>")
    out.append(p + "Best wishes,<br><br>Chad Gracia<br>"
               "Registered Representative, Rainmaker Securities<br>"
               "WhatsApp: +1-917-549-8969</p>")
    if fl.get("sources"):
        out.append('<p style="font-size:12px;color:#555555;margin:0 0 20px 0;">Sources: '
                   + ", ".join('<a href="' + escape(str(u), quote=True) + '" style="color:#0563C1;">'
                               + escape(str(t)) + "</a>" for t, u in fl["sources"]) + "</p>")
    out.append(MAILER_DISCLOSURE_HTML)
    out.append(_weekly_unsub_footer_html(person_id))
    out.append("</div>")
    return "".join(out)


def _news_content_error(data):
    """Why flyer / skip_person_ids can't be used, or "" when fine."""
    skip = data.get("skip_person_ids")
    if skip is not None and not (isinstance(skip, list) and all(str(i).strip().isdigit() for i in skip)):
        return "skip_person_ids must be a list of person ids"
    fl = data.get("flyer")
    if fl is None:
        return ""
    if not isinstance(fl, dict):
        return "flyer must be an object"
    if len(data.get("items") or []) != 1 or not str(data["items"][0].get("deal_id") or "").isdigit():
        return "a flyer needs exactly one item with a deal_id"
    for key in ("terms", "sources"):
        rows = fl.get(key) or []
        if not isinstance(rows, list) or not all(isinstance(r, list) and len(r) == 2 for r in rows):
            return key + " must be a list of pairs"
    if not all(str(u).startswith("https://") for _t, u in fl.get("sources") or []):
        return "sources must be https links"
    if not all(isinstance(x, dict) for x in fl.get("sections") or []):
        return "sections must be objects"
    return ""


def _news_skip_pids(content):
    return {str(i).strip() for i in content.get("skip_person_ids") or []}


def _render_news_email(first_name, person_id, content):
    if content.get("flyer"):
        return _render_flyer_email(first_name, person_id, content)
    if content.get("letter"):
        return _render_letter_email(first_name, person_id, content)
    greet = "Hello " + escape(first_name) + "," if first_name else "Hello,"
    daily_url = (MAILER_BASE_URL + "?view=daily&amp;pid=" + str(person_id)
                 + "&amp;t=" + _mailer_token(person_id, "daily"))
    out = [
        '<div style="font-family:Aptos,Calibri,\'Segoe UI\',Helvetica,Arial,sans-serif;'
        'font-size:11pt;color:#000000;">',
        '<a href="' + MAILER_BASE_URL + '?view=click&pid=' + str(person_id)
        + '&hp=1&t=' + _mailer_token(person_id, "hp") + '" '
        'style="display:none;visibility:hidden;color:#ffffff;font-size:1px;">&#8203;</a>',
    ]
    if not content.get("hide_title"):
        out.append('<h1 style="font-size:18px;margin:0 0 18px 0;color:#111827;">Pre-IPO Secondary '
                   "Opportunities from the Gracia Group</h1>")
    if not content.get("hide_daily"):
        out += [
            '<div style="border:1px solid #cdc9c0;border-left:4px solid #3d5a73;background:#f7f6f3;'
            'border-radius:6px;padding:16px 20px;margin:0 0 22px 0;">',
            '<p style="font-size:11px;letter-spacing:.08em;text-transform:uppercase;'
            'color:#3d5a73;font-weight:700;margin:0 0 6px 0;">New &mdash; Daily Highlight</p>',
            '<p style="font-size:14px;margin:0 0 12px 0;">One trade that stands out, in your inbox '
            "each day: a recent news item, a distressed seller, limited supply &mdash; or a deal that "
            "for various reasons is not published in our main books. Be among the first to see these "
            "opportunities. Stop any time.</p>",
            '<a href="' + daily_url + '" style="display:inline-block;background:#3d5a73;color:#ffffff;'
            'font-size:14px;font-weight:600;padding:10px 18px;border-radius:6px;text-decoration:none;">'
            "Get the Daily Highlight</a></div>",
        ]
    out.append('<p style="font-size:11pt;margin:0 0 1em 0;">' + greet + "</p>")
    if (content.get("intro") or "").strip():
        for chunk in re.split(r"\n\s*\n", str(content.get("intro")).replace("\r\n", "\n")):
            if chunk.strip():
                out.append(_news_para_html(chunk.strip()).replace("\n", "<br>"))
    for i, it in enumerate(content.get("items") or [], start=1):
        did = _normalize_id(it.get("deal_id"))
        co = escape(str(it.get("company") or ""))
        head = escape(str(it.get("headline") or ""))
        email_co = str(it.get("email_co") or "").strip()
        if did:
            link = _news_click_url(person_id, did)
            btn = "Details and bidding &rarr;"
        elif email_co:
            link = _mailer_click_url_co(person_id, email_co) + "&m=1"
            btn = "Click to learn more &rarr;"
        else:
            link = "https://trades.graciagroup.com/"
            btn = "Details and bidding &rarr;"
        if str(it.get("button_label") or "").strip():
            btn = escape(str(it.get("button_label")).strip())
        if i > 1:
            out.append('<hr style="border:none;border-top:1px solid #e5e7eb;margin:18px 0;">')
        num = (str(i) + ". ") if len(content.get("items") or []) > 1 else ""
        out.append('<p style="font-size:16px;font-weight:700;margin:0 0 8px 0;color:#111827;">'
                   + num + '<a href="' + link + '" style="color:#111827;text-decoration:none;">'
                   + co + "</a>"
                   + (' <span style="font-weight:400;color:#4b5563;">&mdash; ' + head + "</span>" if head else "")
                   + "</p>")
        for p in it.get("paras") or []:
            out.append(_news_para_html(p))
        out.append('<p style="margin:0 0 6px 0;"><a href="' + link + '" style="display:inline-block;'
                   'background:#3d5a73;color:#ffffff;font-size:13px;font-weight:600;padding:7px 14px;'
                   'border-radius:6px;text-decoration:none;">' + btn + '</a></p>')
        src = str(it.get("sources") or "").strip()
        if src:
            out.append('<p style="font-size:12px;color:#6b7280;margin:0;">News sources: ' + escape(src) + "</p>")
    out.append('<p style="font-size:11pt;margin:28px 0 1em 0;">Best wishes,<br><br>Chad Gracia<br>'
               "Registered Representative, Rainmaker Securities<br>"
               "WhatsApp: +1-917-549-8969</p>")
    _ps = str(content.get("ps") or "").strip()
    if _ps:
        out.append(_news_para_html(_ps))
    out.append('<p style="font-size:11pt;margin:0 0 1em 0;">Indications for Accredited Investors: '
               '<a href="https://trades.graciagroup.com/" style="color:#0563C1;">'
               "https://trades.graciagroup.com/</a></p>")
    out.append('<p style="font-size:11pt;margin:0 0 1em 0;">PS: Want a daily highlight on a single '
               'transaction? <a href="' + daily_url + '" style="color:#0563C1;">Click here to receive '
               "the Daily Highlight</a>. Unsubscribe any time.</p>")
    out.append(MAILER_DISCLOSURE_HTML)
    out.append("</div>")
    return "".join(out)


def _handle_news_save(body):
    raw = str(body.get("content") or "")
    try:
        data = json.loads(raw)
        assert isinstance(data, dict) and isinstance(data.get("items"), list)
        for it in data["items"]:
            assert isinstance(it, dict) and (
                str(it.get("deal_id") or "").isdigit()
                or (isinstance(it.get("email_co"), str) and it["email_co"].strip()))
    except Exception as e:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "Invalid JSON: " + str(e)})}
    bad = _news_content_error(data)
    if bad:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": bad})}
    subj = str(body.get("subject") or "").strip()
    sid = str(body.get("search_id") or "").strip()
    if subj:
        data["_subject"] = subj
    if sid.isdigit():
        data["_search_id"] = sid
    _save_news_mailer(data)
    resp = {"ok": True, "count": len(data["items"])}
    try:
        warning = _news_visibility_warning(
            _news_visibility_blocks(boto3.client("s3", region_name=S3_REGION), data))
    except Exception as e:
        print(f"visibility: lookup failed; no visibility filtering: {type(e).__name__}")
        warning = ""
    if warning:
        resp["warning"] = warning
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(resp)}


def _handle_news_test(body):
    s3 = boto3.client("s3", region_name=S3_REGION)
    content = _load_news_mailer(s3)
    subject = str(body.get("subject") or "").strip() or "TEST — news mailer"
    _sid = str(body.get("search_id") or "").strip()
    _changed = False
    if str(body.get("subject") or "").strip() and content.get("_subject") != subject:
        content["_subject"] = subject
        _changed = True
    if _sid.isdigit() and content.get("_search_id") != _sid:
        content["_search_id"] = _sid
        _changed = True
    if _changed:
        _save_news_mailer(content)
    send_content = _news_send_content(content)[0]
    html = _render_news_email("Chad", MAILER_PREVIEW_PID, send_content)
    warning = _news_visibility_warning(_news_visibility_blocks(s3, send_content))
    boto3.client("ses", region_name=SES_REGION).send_email(
        Source=MAILER_FROM,
        Destination={"ToAddresses": ["cgracia@rainmakersecurities.com"]},
        ReplyToAddresses=["cgracia@rainmakersecurities.com"],
        Message={"Subject": {"Data": "[TEST] " + subject, "Charset": "UTF-8"},
                 "Body": {"Html": {"Data": html, "Charset": "UTF-8"}}},
    )
    resp = {"ok": True}
    if warning:
        resp["warning"] = warning
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(resp)}


ARCHIVE_TO = "cgracia@rainmakersecurities.com"


def _archive_csv_rows(all_rows, blocked_rows, excluded_rows, limited_rows, outcome):
    """recipients.csv rows for every saved-search row. outcome maps lowercased
    email -> (status, sent_at_utc) for rows the send loop reached."""
    blocked = {r[1].lower() for r in blocked_rows}
    excluded = {r[1].lower() for r in excluded_rows}
    limited = {r[1].lower() for r in limited_rows}
    out = []
    for r in all_rows:
        key = r[1].lower()
        if key in blocked:
            st, ts = "blocked", ""
        elif key in excluded:
            st, ts = "excluded", ""
        elif key in limited:
            st, ts = "not_sent_limit", ""
        else:
            st, ts = outcome.get(key, ("failed", ""))
        out.append((r[0], r[1], r[2], st, ts))
    return out


def _send_bulk_archive(ses, mailer_label, subject, stats, render_html, csv_rows):
    """One compliance archive email for a finished bulk send. render_html and
    csv_rows are callables. Never raises: returns None on success, or the
    failure reason."""
    try:
        import csv
        import io
        from email.mime.application import MIMEApplication
        from email.mime.multipart import MIMEMultipart
        from email.mime.text import MIMEText

        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        header = (
            '<div style="font-family:Arial,sans-serif;font-size:14px;color:#111827;">'
            '<p style="font-size:16px;font-weight:700;margin:0 0 8px 0;">Bulk send archive</p>'
            + "".join('<div>' + escape(k) + ": " + escape(str(v)) + "</div>"
                      for k, v in [("Mailer", mailer_label)] + list(stats))
            + "</div>"
        )
        html = header + '<hr style="margin:16px 0;">' + render_html()
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["first_name", "email", "person_id", "status", "sent_at_utc"])
        for row in csv_rows():
            w.writerow(["" if v is None else v for v in row])
        msg = MIMEMultipart("mixed")
        msg["Subject"] = "Archive: " + subject + " — " + stamp
        msg["From"] = FROM_ADDR
        msg["To"] = ARCHIVE_TO
        msg.attach(MIMEText(html, "html", "utf-8"))
        att = MIMEApplication(buf.getvalue().encode("utf-8"), _subtype="csv")
        att.add_header("Content-Disposition", "attachment", filename="recipients.csv")
        msg.attach(att)
        ses.send_raw_email(Source=FROM_ADDR, Destinations=[ARCHIVE_TO],
                           RawMessage={"Data": msg.as_string()})
        return None
    except Exception as e:
        reason = f"{type(e).__name__}: {e}"
        print(f"bulk send archive failed ({mailer_label}): {reason}")
        return reason


SEND_LOCK_KEY = "mailer-send-lock.json"
SEND_LOCK_STALE_SECS = 30 * 60  # backstop: any lock this old is free
SEND_LOCK_DEAD_SECS = 5 * 60  # unreleased lock with no heartbeat for this long is dead


def _send_progress_key(kind, subject):
    """Per-subject dedupe file: a resend with the same subject skips everyone in it."""
    h = hashlib.sha256((kind + "|" + subject.strip().lower()).encode("utf-8")).hexdigest()[:12]
    return "mailer-send-" + h + ".json"


SEND_DEDUPE_DAYS = 3  # a recipient is skipped only if sent this kind+subject within this many days
SKIPPED_RECENT_LABEL = "Skipped (received this subject in last " + str(SEND_DEDUPE_DAYS) + " days)"


def _prune_sent_at(sent_at, now):
    """Keep only {email: iso} entries sent within SEND_DEDUPE_DAYS of now (unparseable = dropped)."""
    cutoff = now - timedelta(days=SEND_DEDUPE_DAYS)
    out = {}
    for e, iso in (sent_at or {}).items():
        try:
            ts = datetime.fromisoformat(str(iso))
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
        except Exception:
            continue
        if ts > cutoff:
            out[str(e).strip().lower()] = ts.astimezone(timezone.utc).isoformat()
    return out


def _load_recent_sent(s3, progress_key):
    """{lowercased email: UTC ISO} of addresses sent this kind+subject in the last SEND_DEDUPE_DAYS.
    Old-format files (only a "sent" list) count every address as sent at the object's LastModified
    (now if S3 gives none). Missing/unreadable file = {} (as before)."""
    now = datetime.now(timezone.utc)
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=progress_key)
        doc = json.loads(obj["Body"].read())
    except Exception:
        return {}
    if not isinstance(doc, dict):
        return {}
    sent_at = doc.get("sent_at")
    if not isinstance(sent_at, dict):
        lm = obj.get("LastModified")
        if isinstance(lm, datetime):
            stamp = (lm if lm.tzinfo else lm.replace(tzinfo=timezone.utc)).isoformat()
        else:
            stamp = now.isoformat()
        sent_at = {str(e): stamp for e in (doc.get("sent") or [])}
    return _prune_sent_at(sent_at, now)


def _save_recent_sent(s3, progress_key, sent_at):
    """Write the pruned map plus the legacy "sent" list. Raises on S3 error (callers log it)."""
    kept = _prune_sent_at(sent_at, datetime.now(timezone.utc))
    s3.put_object(Bucket=S3_BUCKET, Key=progress_key,
                  Body=json.dumps({"sent_at": kept, "sent": sorted(kept)}).encode("utf-8"),
                  ContentType="application/json")


def _bulk_recipients(search_id, referral_emails, lim_raw="", log_blocked=False, skip_pids=()):
    """The bulk-send recipient pipeline shared by the sends and their prechecks:
    fetch -> split blocked -> drop Referral – Client -> limit."""
    rows, missing = _fetch_mailer_rows(search_id)
    all_rows = list(rows)
    rows, blocked_rows = _split_blocked(rows)
    unsub = _load_unsubscribed(boto3.client("s3", region_name=S3_REGION))
    unsub_rows = [r for r in rows if _row_unsubscribed(r, unsub)]
    if unsub_rows:
        rows = [r for r in rows if not _row_unsubscribed(r, unsub)]
        blocked_rows = blocked_rows + unsub_rows
    if log_blocked:
        for r in blocked_rows:
            print(f"mailer blocked: {r[1]}")
    def _excluded(r):
        return r[1].strip().lower() in referral_emails or str(_normalize_id(r[2])) in skip_pids
    excluded_rows = [r for r in rows if _excluded(r)]
    rows = [r for r in rows if not _excluded(r)]
    limited_rows = []
    lim_raw = str(lim_raw or "").strip()
    if lim_raw.isdigit() and int(lim_raw) > 0:
        limited_rows = rows[int(lim_raw):]
        rows = rows[:int(lim_raw)]
    return {"all_rows": all_rows, "rows": rows, "missing": missing, "blocked_rows": blocked_rows,
            "excluded_rows": excluded_rows, "limited_rows": limited_rows}


def _bulk_skip_reason(row, recent):
    """CSV status for a row the send will skip, or None if it will be emailed."""
    if row[1].lower() in recent:
        return "skipped_already_sent"
    if _normalize_id(row[2]) is None:
        return "skipped_no_person_id"
    return None


def _bulk_precheck(body, kind, use_limit):
    """Read-only preview of a bulk send: same recipient pipeline and dedupe as the send.
    No send lock, no SES send, no S3 or Pipeline write."""
    subject = str(body.get("subject") or "").strip()
    if not subject:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "subject required"})}
    sid_raw = str(body.get("search_id") or "").strip()
    search_id = int(sid_raw) if sid_raw.isdigit() else MAILER_SEARCH_ID
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        referral_emails = _pd_referral_client_emails(s3)
        skip = _news_skip_pids(_load_news_mailer(s3)) if kind == "news" else ()
        r = _bulk_recipients(search_id, referral_emails, body.get("limit") if use_limit else "", skip_pids=skip)
        recent = _load_recent_sent(s3, _send_progress_key(kind, subject))
    except Exception as e:
        print(f"{kind} send precheck failed: {type(e).__name__}")
        return {"statusCode": 500, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "precheck failed"})}
    will_send = skipped_recent = 0
    for row in r["rows"]:
        why = _bulk_skip_reason(row, recent)
        if why is None:
            will_send += 1
        elif why == "skipped_already_sent":
            skipped_recent += 1
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True, "total": len(r["all_rows"]), "will_send": will_send,
                                "skipped_recent": skipped_recent, "days": SEND_DEDUPE_DAYS, "blocked": len(r["blocked_rows"]),
                                "excluded": len(r["excluded_rows"])})}


def _lock_ts(iso):
    try:
        return datetime.fromisoformat(iso).timestamp()
    except Exception:
        return None


def _lock_progress_ts(held):
    """Last sign of life: heartbeat_at, else started_at (None if neither parses)."""
    return _lock_ts(held.get("heartbeat_at")) or _lock_ts(held.get("started_at"))


def _hhmm(iso, tz):
    try:
        return datetime.fromisoformat(iso).astimezone(tz).strftime("%H:%M")
    except Exception:
        return "?"


def _send_lock_conflict(held):
    held = held if isinstance(held, dict) else {}
    started = held.get("started_at")
    progress = held.get("heartbeat_at") or started
    msg = ("A send is already running (started " + _hhmm(started, timezone.utc) + " UTC, last progress "
           + _hhmm(progress, timezone.utc) + " UTC, " + str(held.get("sent_so_far") or 0)
           + " sent so far). Check your send report email before trying again.")
    return {"statusCode": 409, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": False, "error": msg})}


def _send_lock_free(held, now_ts):
    """Why an existing lock may be taken ("released"/"dead"/"stale"/"unreadable"), or None if it is live."""
    if not isinstance(held, dict):
        return "unreadable"
    if held.get("released"):
        return "released"
    started = _lock_ts(held.get("started_at"))
    if started is None:
        return "unreadable"
    if now_ts - started >= SEND_LOCK_STALE_SECS:
        return "stale"
    if now_ts - (_lock_progress_ts(held) or started) >= SEND_LOCK_DEAD_SECS:
        return "dead"
    return None


def _acquire_send_lock(s3, kind, subject):
    """Take the bulk-send lock. Returns (started_at, None) when held, or (None, response)
    to return instead of sending (409 while another send is running)."""
    started_at = datetime.now(timezone.utc).isoformat()
    body = json.dumps({"kind": kind, "subject": subject, "started_at": started_at}).encode("utf-8")
    for _attempt in range(2):
        try:
            s3.put_object(Bucket=S3_BUCKET, Key=SEND_LOCK_KEY, Body=body,
                          ContentType="application/json", IfNoneMatch="*")
            return started_at, None
        except Exception as e:
            code, http = _pd_s3_err(e)
            if code not in ("PreconditionFailed", "ConditionalRequestConflict") and http not in (412, 409):
                return None, {"statusCode": 503, "headers": {"Content-Type": "application/json"},
                              "body": json.dumps({"ok": False, "error": "Could not take the send lock ("
                                                  + type(e).__name__ + "); nothing was sent."})}
        try:
            obj = s3.get_object(Bucket=S3_BUCKET, Key=SEND_LOCK_KEY)
        except Exception:
            continue  # vanished between our put and get: try to create it again
        try:
            held = json.loads(obj["Body"].read())
        except Exception:
            held = None
        why = _send_lock_free(held, datetime.now(timezone.utc).timestamp())
        if not why:
            return None, _send_lock_conflict(held)
        try:
            kw = {"IfMatch": obj["ETag"]} if obj.get("ETag") else {}
            s3.put_object(Bucket=S3_BUCKET, Key=SEND_LOCK_KEY, Body=body,
                          ContentType="application/json", **kw)
            prev = held.get("started_at") if isinstance(held, dict) else None
            print(f"send lock: took over {why} lock started {prev}")
            return started_at, None
        except Exception:
            return None, _send_lock_conflict(held)  # someone else took it over first
    return None, _send_lock_conflict(None)


def _rewrite_send_lock(s3, started_at, **fields):
    """Overwrite the lock with extra fields if it is still ours (same started_at), conditional
    on the ETag just read. Returns "ok", "not_ours", or raises on any S3 error."""
    obj = s3.get_object(Bucket=S3_BUCKET, Key=SEND_LOCK_KEY)
    held = json.loads(obj["Body"].read())
    if held.get("started_at") != started_at:
        return "not_ours"
    doc = {"kind": held.get("kind"), "subject": held.get("subject"), "started_at": started_at,
           "heartbeat_at": held.get("heartbeat_at") or started_at,
           "sent_so_far": held.get("sent_so_far") or 0}
    doc.update(fields)
    kw = {"IfMatch": obj["ETag"]} if obj.get("ETag") else {}
    s3.put_object(Bucket=S3_BUCKET, Key=SEND_LOCK_KEY, Body=json.dumps(doc).encode("utf-8"),
                  ContentType="application/json", **kw)
    return "ok"


def _heartbeat_send_lock(s3, started_at, sent):
    """Record progress on our lock. Failures are printed only."""
    try:
        if _rewrite_send_lock(s3, started_at, heartbeat_at=datetime.now(timezone.utc).isoformat(),
                              sent_so_far=sent) == "not_ours":
            print("send lock heartbeat skipped: lock no longer ours")
    except Exception as e:
        print(f"send lock heartbeat failed: {e}")


def _release_send_lock(s3, started_at, sent=None):
    """Mark the lock released (overwrite, never delete) if it is still ours.
    Returns True on success (or when it is no longer ours), False on any failure."""
    try:
        now = datetime.now(timezone.utc).isoformat()
        fields = {"released": True, "released_at": now}
        if sent is not None:
            fields.update(heartbeat_at=now, sent_so_far=sent)
        if _rewrite_send_lock(s3, started_at, **fields) == "not_ours":
            print("send lock release: lock no longer ours, left as is")
        return True
    except Exception as e:
        print(f"send lock release failed: {e}")
        return False


SEND_LOCK_WARNING = "WARNING: send lock was NOT released — the next send will be refused for up to 5 minutes."


def _send_lock_status_html(s3):
    """One grey line under the composer send row describing the last bulk send (read-only)."""
    try:
        held = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=SEND_LOCK_KEY)["Body"].read())
        started = held["started_at"]
        if _lock_ts(started) is None:
            raise ValueError("bad started_at")
        tz, _label = _kyiv_tz()
        progress = held.get("heartbeat_at") or started
        if held.get("released"):
            state = "Finished"
        else:
            age = datetime.now(timezone.utc).timestamp() - (_lock_progress_ts(held) or _lock_ts(started))
            state = ("Running" if age < SEND_LOCK_DEAD_SECS
                     else "Stopped — no progress for " + str(int(age // 60)) + " min")
        text = ("Last send: " + str(held.get("subject") or "") + " · started " + _hhmm(started, tz)
                + " Kyiv · last progress " + _hhmm(progress, tz) + " Kyiv · "
                + str(held.get("sent_so_far") or 0) + " sent · " + state)
    except Exception:
        text = "No send recorded yet."
    return ('<p id="send-lock-status" style="color:#6b7280;font-size:12px;margin:-4px 0 12px 0;">'
            + escape(text) + "</p>")


def _handle_news_send(body):
    subject = str(body.get("subject") or "").strip()
    if not subject:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "subject required"})}
    sid_raw = str(body.get("search_id") or "").strip()
    search_id = int(sid_raw) if sid_raw.isdigit() else MAILER_SEARCH_ID
    s3 = boto3.client("s3", region_name=S3_REGION)
    gate = _restricted_send_gate(s3)
    if gate:
        return {"statusCode": 503, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": gate})}
    content = _news_send_content(_load_news_mailer(s3))[0]
    if not content.get("items") and not str(content.get("intro") or "").strip():
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "nothing to send: no intro and no items"})}
    vis_blocks = _news_visibility_blocks(s3, content)
    if vis_blocks:
        print("news send refused: visibility " + ", ".join(did for did, _, _ in vis_blocks))
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": _news_visibility_warning(vis_blocks)})}
    try:
        referral_emails = _pd_referral_client_emails(s3)
    except Exception as e:
        return _pd_abort_send("News mailer", f"{type(e).__name__}: {e}")
    lock_at, lock_resp = _acquire_send_lock(s3, "news", subject)
    if lock_resp:
        return lock_resp
    lock_released = None
    try:
        rcp = _bulk_recipients(search_id, referral_emails, log_blocked=True,
                               skip_pids=_news_skip_pids(content))
        rows, missing, all_rows = rcp["rows"], rcp["missing"], rcp["all_rows"]
        blocked_rows, excluded_rows = rcp["blocked_rows"], rcp["excluded_rows"]
        blocked, excluded = len(blocked_rows), len(excluded_rows)
        progress_key = _send_progress_key("news", subject)
        already = _load_recent_sent(s3, progress_key)
        ses = boto3.client("ses", region_name=SES_REGION)
        sent, failed, skipped_recent, skipped_no_pid = 0, 0, 0, 0
        new_times = {}
        outcome = {}

        def _flush():
            try:
                _save_recent_sent(s3, progress_key, already)
            except Exception as e:
                print(f"news send progress write failed: {e}")
            _merge_send_times(s3, new_times)
            new_times.clear()
            _heartbeat_send_lock(s3, lock_at, sent)

        for row in rows:
            first, email, pid = row[:3]
            key = email.lower()
            why = _bulk_skip_reason(row, already)
            if why:
                if why == "skipped_already_sent":
                    skipped_recent += 1
                else:
                    skipped_no_pid += 1
                outcome[key] = (why, "")
                continue
            npid = _normalize_id(pid)
            try:
                html = _render_news_email(first, npid, content)
                ses.send_email(
                    Source=MAILER_FROM,
                    Destination={"ToAddresses": [email]},
                    ReplyToAddresses=["cgracia@rainmakersecurities.com"],
                    Message={"Subject": {"Data": subject, "Charset": "UTF-8"},
                             "Body": {"Html": {"Data": html, "Charset": "UTF-8"}}},
                )
                already[key] = datetime.now(timezone.utc).isoformat()
                new_times[str(npid)] = datetime.now(timezone.utc).timestamp()
                sent += 1
                outcome[key] = ("sent", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
            except Exception as e:
                failed += 1
                outcome[key] = ("failed", "")
                print(f"news send failed to {email}: {e}")
            if sent and sent % 10 == 0:
                _flush()
        _flush()
        archive_err = None
        if sent > 0:
            archive_err = _send_bulk_archive(
                ses, "News mailer", subject,
                [("Sent", sent), ("Failed", failed), (SKIPPED_RECENT_LABEL, skipped_recent), ("Blocked", blocked),
                 ("Excluded (Referral – Client)", excluded), ("Saved search", search_id), ("Dedupe file", progress_key),
                 ("Limit", "none")],
                lambda: _render_news_email("Chad", MAILER_PREVIEW_PID, content),
                lambda: _archive_csv_rows(all_rows, blocked_rows, excluded_rows, [], outcome))
        lock_released = _release_send_lock(s3, lock_at, sent)
        report = (("" if lock_released else SEND_LOCK_WARNING + "\n\n")
                  + "News mailer send complete.\n\nSubject: " + subject
                  + "\nSaved search: " + str(search_id)
                  + "\nSent: " + str(sent)
                  + "\n" + SKIPPED_RECENT_LABEL + ": " + str(skipped_recent)
                  + "\nSkipped (no person id): " + str(skipped_no_pid)
                  + "\nFailed: " + str(failed)
                  + "\nNo email on record: " + str(len(missing))
                  + "\nExcluded (Referral – Client): " + str(excluded)
                  + "\nBlocked: " + str(blocked)
                  + "\nItems: " + str(len(content.get("items") or [])) + "\n"
                  + "Dedupe file: " + progress_key + "\n"
                  + ("ARCHIVE EMAIL FAILED: " + archive_err + "\n" if archive_err else ""))
        try:
            ses.send_email(
                Source=FROM_ADDR,
                Destination={"ToAddresses": TO_ADDRS},
                Message={"Subject": {"Data": "News mailer sent: " + str(sent) + " recipients"
                                     + ("" if lock_released else " (lock not released)"), "Charset": "UTF-8"},
                         "Body": {"Text": {"Data": report, "Charset": "UTF-8"}}},
            )
        except Exception as e:
            print(f"news send report failed: {e}")
        return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": True, "sent": sent, "failed": failed,
                                    "skipped": skipped_recent + skipped_no_pid,
                                    "skipped_recent": skipped_recent, "skipped_no_person_id": skipped_no_pid,
                                    "excluded_referral_client": excluded, "blocked": blocked})}
    finally:
        if lock_released is None:  # safety net: an exception skipped the normal release
            _release_send_lock(s3, lock_at)


NEWS_COMPOSER_SCRIPT = """
<script>
(function () {
  var sv = document.getElementById('news-save');
  var ta = document.getElementById('news-json');
  if (sv) sv.addEventListener('click', function () {
    sv.disabled = true; sv.textContent = 'Saving…';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action: 'news_save', content: ta.value,
        subject: (document.getElementById('news-subject').value || '').trim(),
        search_id: (document.getElementById('news-search').value || '').trim()})
    }).then(function (r) { return r.json(); }).then(function (j) {
      if (j.ok) {
        if (j.warning) alert(j.warning);
        var u = new URL(window.location.href);
        u.searchParams.set('r', Date.now().toString());
        window.location.href = u.toString();
      }
      else { alert(j.error || 'Save failed'); sv.disabled = false; sv.textContent = 'Save & update preview'; }
    }).catch(function () { alert('Save failed'); sv.disabled = false; sv.textContent = 'Save & update preview'; });
  });
  function bulkPrecheck(payload, done) {
    var fallback = 'Could not check for recent duplicates.';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload)
    }).then(function (r) { return r.json(); }).then(function (j) {
      if (!j || !j.ok) { done(fallback); return; }
      var n = function (x) { return Number(x || 0).toLocaleString('en-US'); };
      done(n(j.total) + ' on the list. ' + n(j.skipped_recent) + ' received this subject in the last ' + (j.days || 3) + ' days and will be skipped. '
        + n(j.will_send) + ' will be emailed now.');
    }).catch(function () { done(fallback); });
  }
  var snd = document.getElementById('news-send');
  if (snd) snd.addEventListener('click', function () {
    var subj = (document.getElementById('news-subject').value || '').trim();
    var sid = (document.getElementById('news-search').value || '').trim();
    if (!subj) { alert('Enter a subject line first.'); return; }
    if (!/^\\d+$/.test(sid)) { alert('Saved search ID must be a number.'); return; }
    snd.disabled = true; snd.textContent = 'Checking…';
    bulkPrecheck({action: 'news_send_precheck', subject: subj, search_id: sid}, function (line) {
    var ok = prompt('This emails every recipient in saved search ' + sid + '.\\n' + line + '\\nType SEND to confirm.');
    if (ok !== 'SEND') { snd.textContent = 'Cancelled: type SEND in capitals to send'; snd.disabled = false; return; }
    snd.disabled = true; snd.textContent = 'Sending… (takes a few minutes)';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action: 'news_send', subject: subj, search_id: sid})
    }).then(function (r) {
      return r.json().then(function (j) { j._status = r.status; return j; });
    }).then(function (j) {
      snd.textContent = j.ok ? ('Sent to ' + j.sent + ' ✓')
        : (j._status === 409 ? j.error : ('Failed: ' + (j.error || 'try again')));
      snd.disabled = false;
    }).catch(function () {
      snd.textContent = 'Connection lost — the send may still be running. Check your send report email before doing anything.';
    });
    });
  });
  var tst = document.getElementById('news-test');
  if (tst) tst.addEventListener('click', function () {
    var subj = (document.getElementById('news-subject').value || '').trim();
    tst.disabled = true; tst.textContent = 'Sending…';
    fetch(window.location.href, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action: 'news_test', subject: subj,
        search_id: (document.getElementById('news-search').value || '').trim()})
    }).then(function (r) { return r.json(); }).then(function (j) {
      tst.textContent = j.ok ? 'Test sent ✓' : 'Failed — try again';
      tst.disabled = false;
      if (j.ok && j.warning) alert(j.warning);
    }).catch(function () { tst.textContent = 'Failed — try again'; tst.disabled = false; });
  });
})();
</script>
"""


def _render_news_composer(pid):
    s3 = boto3.client("s3", region_name=S3_REGION)
    content = _load_news_mailer(s3)
    send_content, n_blocked = _news_send_content(content)
    email_html = _render_news_email("Chad", pid, send_content)
    blocked_html = ('<p style="color:#b91c1c;font-size:13px;font-weight:600;margin:0 0 12px 0;">'
                    "Restricted company item removed &mdash; RMS does not trade it.</p>"
                    if n_blocked else "")
    vis_warning = _news_visibility_warning(_news_visibility_blocks(s3, send_content))
    if vis_warning:
        blocked_html += ('<p style="color:#b91c1c;font-size:13px;font-weight:600;margin:0 0 12px 0;">'
                         + escape(vis_warning) + "</p>")
    saved_subject = str(content.get("_subject") or "Recent news and deal updates for ten pre-IPO opportunities")
    saved_search = str(content.get("_search_id") or "19530439")
    raw = json.dumps({k: v for k, v in content.items() if not str(k).startswith("_")},
                     ensure_ascii=False, indent=2)
    html = (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        "<title>Daily Brief · GG Admin</title>"
        '<link rel="icon" href="data:image/svg+xml,<svg xmlns=%22http://www.w3.org/2000/svg%22 viewBox=%220 0 100 100%22><text y=%22.9em%22 font-size=%2290%22>✉️</text></svg>">'
        "</head>"
        '<body style="margin:0;background:#f3f4f6;font-family:-apple-system,BlinkMacSystemFont,'
        "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;\">"
        '<div style="max-width:960px;margin:0 auto;padding:24px;">'
        '<h1 style="font-size:20px;margin:0 0 4px 0;">News mailer</h1>'
        '<p style="color:#6b7280;font-size:13px;margin:0 0 12px 0;">Edit the content JSON, save, and the '
        "preview updates. Step 1: nothing is sent to the list from this page.</p>"
        + blocked_html +
        '<textarea id="news-json" spellcheck="false" style="width:100%;height:320px;padding:10px;'
        "border:1px solid #d1d5db;border-radius:6px;font-family:Menlo,Consolas,monospace;font-size:12px;"
        'box-sizing:border-box;">' + escape(raw) + "</textarea>"
        '<div style="margin:10px 0 16px 0;">'
        '<button type="button" id="news-save" style="padding:8px 18px;border:1px solid #d1d5db;'
        "background:#ffffff;color:#374151;font-size:14px;font-weight:500;border-radius:6px;"
        'cursor:pointer;font-family:inherit;">Save &amp; update preview</button>'
        '<input type="text" id="news-subject" value="' + escape(saved_subject) + '" '
        'style="margin-left:10px;padding:8px 10px;border:1px solid #d1d5db;border-radius:6px;font-size:14px;'
        'font-family:inherit;width:420px;max-width:100%;">'
        '<button type="button" id="news-test" style="margin-left:8px;padding:8px 18px;border:1px solid #3d5a73;'
        "background:#3d5a73;color:#ffffff;font-size:14px;font-weight:600;border-radius:6px;cursor:pointer;"
        'font-family:inherit;">Send test to cgracia@rainmakersecurities.com</button>'
        "</div>"
        '<div style="margin:0 0 16px 0;">'
        '<input type="text" id="news-search" inputmode="numeric" value="' + escape(saved_search) + '" '
        'style="padding:8px 10px;border:1px solid #d1d5db;border-radius:6px;font-size:14px;'
        'font-family:inherit;width:160px;">'
        '<span style="font-size:13px;color:#6b7280;margin-left:8px;">Pipeline saved search ID (19530439 = Weekly Mailer Leads)</span>'
        '<button type="button" id="news-send" style="margin-left:12px;padding:8px 18px;'
        "border:1px solid #b91c1c;background:#b91c1c;color:#ffffff;font-size:14px;font-weight:700;"
        'border-radius:6px;cursor:pointer;font-family:inherit;">Send to list</button>'
        "</div>"
        + _send_lock_status_html(s3) +
        '<p style="color:#6b7280;font-size:13px;margin:0 0 8px 0;">Preview as recipient</p>'
        '<div style="background:#ffffff;border:1px solid #e5e7eb;border-radius:6px;">'
        + email_html + "</div></div>"
        + NEWS_COMPOSER_SCRIPT
        + "</body></html>"
    )
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"},
            "body": html}


MAILER_FROM = "Chad Gracia <cgracia@graciagroup.com>"

MAILER_DISCLOSURE_HTML = (
    '<hr style="border:none;border-top:1px solid #e5e7eb;margin:20px 0;">'
    '<div style="font-size:11px;color:#6b7280;line-height:1.5;">'
    "<p style=\"margin:0 0 8px 0;\">DISCLOSURE: Rainmaker Securities, LLC (&ldquo;RMS&rdquo;) is a "
    '<a href="https://www.finra.org/#/" style="color:#6b7280;">FINRA</a> registered broker-dealer and '
    '<a href="https://www.sipc.org/" style="color:#6b7280;">SIPC</a> member. Find this broker-dealer and its agents on '
    '<a href="https://brokercheck.finra.org" style="color:#6b7280;">BrokerCheck</a>. Our relationship summary can be found on the '
    '<a href="https://www.rainmakersecurities.com/crs" style="color:#6b7280;">RMS website</a>.</p>'
    '<p style="margin:0 0 8px 0;">RMS is engaged by its clients to make referrals to buyers or sellers of private '
    "securities (&ldquo;Securities&rdquo;). If such client closes a Securities transaction with a buyer or seller so "
    "referred, RMS is entitled to a success fee from the client. Such success fee may be in the form of cash or in "
    "warrants to purchase securities of the client or client&rsquo;s affiliate. RMS or RMS representatives may hold "
    "equity in its issuer clients or in the issuers of securities purchased or sold by the parties to a transaction.</p>"
    '<p style="margin:0 0 8px 0;">This communication is confidential and is addressed only to its intended recipient. '
    "This communication does not represent an offer or solicitation to buy or sell Securities. Such an offer must be "
    "made via definitive legal documentation by the seller of securities.</p>"
    '<p style="margin:0 0 8px 0;">Investments in the Securities are speculative and involve a high degree of risk. '
    "An investor in the Securities should have little to no need for liquidity in the foreseeable future and have "
    "sufficient finances to withstand the loss of the entire investment.</p>"
    '<p style="margin:0 0 8px 0;">RMS does not recommend the purchase or sale of Securities. Potential buyers or '
    "sellers of the Securities should seek professional counsel prior to entering into any transaction.</p>"
    '<p style="margin:0 0 4px 0;font-weight:700;">RISK FACTORS</p>'
    '<p style="margin:0 0 8px 0;">Investments in the Securities are speculative and involve a high degree of risk. '
    "Companies engaging in private placements may be early stage and high risk. You should be able to afford the "
    "increased risk of loss with such investments, including the potential of a total loss.</p>"
    '<p style="margin:0 0 8px 0;">An investor in the Securities should have little to no need for liquidity in the '
    "foreseeable future. Unlike an investment purchased on a stock exchange, an investment in a private placement is "
    "highly illiquid. You will most likely be investing in restricted securities, may have difficulty finding a buyer "
    "for the securities when you can resell and, as a result, may need to hold the securities indefinitely.</p>"
    '<p style="margin:0;">Limited disclosure Information. Companies engaging in private placements are not required '
    "to provide the disclosure that would be required in a registered offering. You may have less information to make "
    "an informed investment decision than, for example, stock purchased on a stock exchange, including information "
    "that may help you determine whether the price asked for the investment is a fair price. Potential buyers or "
    "sellers of the Securities should seek professional counsel prior to entering into any transaction.</p></div>"
)


MAILER_SIGNATURE_HTML = (
    '<p style="font-size:14px;margin:28px 0 0 0;color:#1f2937;">Chad Gracia<br>'
    "Registered Representative, Rainmaker Securities<br>"
    "WhatsApp: +1-917-549-8969</p>"
    '<p style="font-size:14px;margin:10px 0 0 0;">Indications for Accredited Investors: '
    '<a href="https://trades.graciagroup.com/" style="color:#1d4ed8;">https://trades.graciagroup.com/</a></p>'
) + MAILER_DISCLOSURE_HTML


def _handle_mailer_send(body):
    sid_raw = str(body.get("search_id") or "").strip()
    search_id = int(sid_raw) if sid_raw.isdigit() else MAILER_SEARCH_ID
    subject = str(body.get("subject") or "").strip()
    if not subject:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "subject required"})}
    s3 = boto3.client("s3", region_name=S3_REGION)
    gate = _restricted_send_gate(s3)
    if gate:
        return {"statusCode": 503, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": gate})}
    deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
    counts = _mailer_buyer_counts(s3)
    sells_all, buys_all = _mailer_eligible(deals, counts, s3)
    selected = _load_mailer_selection(s3)
    sells = [d for d in sells_all if str(d.get("id")) in selected]
    bids = [d for d in _mailer_live_bids(buys_all) if str(d.get("id")) in selected]
    selected_lc = {str(x).lower() for x in selected}
    buys = [(nm, n) for nm, n in _mailer_buy_companies(s3, counts) if ("c:" + nm).lower() in selected_lc]
    if not sells and not buys and not bids:
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "nothing selected"})}
    try:
        referral_emails = _pd_referral_client_emails(s3)
    except Exception as e:
        return _pd_abort_send("Weekly mailer", f"{type(e).__name__}: {e}")
    lock_at, lock_resp = _acquire_send_lock(s3, "weekly", subject)
    if lock_resp:
        return lock_resp
    lock_released = None
    try:
        note = str(body.get("note") or "")
        _save_weekly_note(s3, note)
        lim_raw = str(body.get("limit") or "").strip()
        rcp = _bulk_recipients(search_id, referral_emails, lim_raw, log_blocked=True)
        rows, missing, all_rows = rcp["rows"], rcp["missing"], rcp["all_rows"]
        blocked_rows, excluded_rows, limited_rows = rcp["blocked_rows"], rcp["excluded_rows"], rcp["limited_rows"]
        blocked, excluded = len(blocked_rows), len(excluded_rows)
        progress_key = _send_progress_key("weekly", subject)
        already = _load_recent_sent(s3, progress_key)
        ses = boto3.client("ses", region_name=SES_REGION)
        sent, failed, skipped_recent, skipped_no_pid = 0, 0, 0, 0
        new_times = {}
        outcome = {}

        def _flush():
            try:
                _save_recent_sent(s3, progress_key, already)
            except Exception as e:
                print(f"mailer send progress write failed: {e}")
            _merge_send_times(s3, new_times)
            new_times.clear()
            _heartbeat_send_lock(s3, lock_at, sent)

        for row in rows:
            first, email, pid = row[:3]
            key = email.lower()
            why = _bulk_skip_reason(row, already)
            if why:
                if why == "skipped_already_sent":
                    skipped_recent += 1
                else:
                    skipped_no_pid += 1
                outcome[key] = (why, "")
                continue
            npid = _normalize_id(pid)
            try:
                html = _render_mailer_email(first, npid, sells, buys, counts, True, note, bids)
                ses.send_email(
                    Source=MAILER_FROM,
                    Destination={"ToAddresses": [email]},
                    ReplyToAddresses=["cgracia@rainmakersecurities.com"],
                    Message={"Subject": {"Data": subject, "Charset": "UTF-8"},
                             "Body": {"Html": {"Data": html, "Charset": "UTF-8"}}},
                )
                already[key] = datetime.now(timezone.utc).isoformat()
                new_times[str(npid)] = datetime.now(timezone.utc).timestamp()
                sent += 1
                outcome[key] = ("sent", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
            except Exception as e:
                failed += 1
                outcome[key] = ("failed", "")
                print(f"mailer send failed to {email}: {e}")
            if sent and sent % 10 == 0:
                _flush()
        _flush()
        archive_err = None
        if sent > 0:
            archive_err = _send_bulk_archive(
                ses, "Weekly newsletter", subject,
                [("Sent", sent), ("Failed", failed), (SKIPPED_RECENT_LABEL, skipped_recent), ("Blocked", blocked),
                 ("Excluded (Referral – Client)", excluded), ("Saved search", search_id), ("Dedupe file", progress_key),
                 ("Limit", lim_raw if lim_raw.isdigit() and int(lim_raw) > 0 else "none")],
                lambda: _render_mailer_email("Chad", MAILER_PREVIEW_PID, sells, buys, counts, True, note, bids),
                lambda: _archive_csv_rows(all_rows, blocked_rows, excluded_rows, limited_rows, outcome))
        lock_released = _release_send_lock(s3, lock_at, sent)
        report = (("" if lock_released else SEND_LOCK_WARNING + "\n\n")
                  + "Weekly mailer send complete.\n\nSubject: " + subject
                  + "\nSent: " + str(sent)
                  + "\n" + SKIPPED_RECENT_LABEL + ": " + str(skipped_recent)
                  + "\nSkipped (no person id): " + str(skipped_no_pid)
                  + "\nFailed: " + str(failed)
                  + "\nNo email on record: " + str(len(missing))
                  + "\nExcluded (Referral – Client): " + str(excluded)
                  + "\nBlocked: " + str(blocked)
                  + "\nSell orders: " + str(len(sells)) + "  Live bids: " + str(len(bids))
                  + "  Buy companies: " + str(len(buys)) + "\n"
                  + "Dedupe file: " + progress_key + "\n"
                  + ("ARCHIVE EMAIL FAILED: " + archive_err + "\n" if archive_err else ""))
        try:
            ses.send_email(
                Source=FROM_ADDR,
                Destination={"ToAddresses": TO_ADDRS},
                Message={"Subject": {"Data": "Weekly mailer sent: " + str(sent) + " recipients"
                                     + ("" if lock_released else " (lock not released)"), "Charset": "UTF-8"},
                         "Body": {"Text": {"Data": report, "Charset": "UTF-8"}}},
            )
        except Exception as e:
            print(f"mailer send report failed: {e}")
        return {"statusCode": 200, "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": True, "sent": sent, "failed": failed,
                                    "skipped": skipped_recent + skipped_no_pid,
                                    "skipped_recent": skipped_recent, "skipped_no_person_id": skipped_no_pid,
                                    "excluded_referral_client": excluded, "blocked": blocked})}
    finally:
        if lock_released is None:  # safety net: an exception skipped the normal release
            _release_send_lock(s3, lock_at)


def _handle_mailer_test(body):
    pid = 1259927678
    subject = str(body.get("subject") or "").strip() or "Live orders this week — Gracia Group"
    s3 = boto3.client("s3", region_name=S3_REGION)
    deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
    counts = _mailer_buyer_counts(s3)
    sells_all, buys_all = _mailer_eligible(deals, counts, s3)
    selected = _load_mailer_selection(s3)
    sells = [d for d in sells_all if str(d.get("id")) in selected]
    bids = [d for d in _mailer_live_bids(buys_all) if str(d.get("id")) in selected]
    selected_lc = {str(x).lower() for x in selected}
    buys = [(nm, n) for nm, n in _mailer_buy_companies(s3, counts) if ("c:" + nm).lower() in selected_lc]
    note = str(body.get("note") or "")
    _save_weekly_note(s3, note)
    email_html = _render_mailer_email("Chad", pid, sells, buys, counts, True, note, bids)
    boto3.client("ses", region_name=SES_REGION).send_email(
        Source=MAILER_FROM,
        Destination={"ToAddresses": ["cgracia@rainmakersecurities.com"]},
        ReplyToAddresses=["cgracia@rainmakersecurities.com"],
        Message={"Subject": {"Data": "[TEST] " + subject, "Charset": "UTF-8"},
                 "Body": {"Html": {"Data": email_html, "Charset": "UTF-8"}}},
    )
    _merge_send_times(s3, {str(pid): datetime.now(timezone.utc).timestamp()})
    return {"statusCode": 200,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": True, "sells": len(sells), "buys": len(buys), "bids": len(bids)})}


def _render_mailer_composer(pid):
    s3 = boto3.client("s3", region_name=S3_REGION)
    deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
    counts = _mailer_buyer_counts(s3)
    sells_all, buys_all = _mailer_eligible(deals, counts, s3)
    buy_cos = _mailer_buy_companies(s3, counts)
    selected = _load_mailer_selection(s3)
    sells = [d for d in sells_all if str(d.get("id")) in selected]
    bids = [d for d in _mailer_live_bids(buys_all) if str(d.get("id")) in selected]
    selected_lc = {str(x).lower() for x in selected}
    buys = [(nm, n) for nm, n in buy_cos if ("c:" + nm).lower() in selected_lc]
    note = _load_weekly_note(s3)
    email_html = _render_mailer_email("Chad", pid, sells, buys, counts, True, note, bids)

    html = (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        "<title>Daily Brief · GG Admin</title>"
        '<link rel="icon" href="data:image/svg+xml,<svg xmlns=%22http://www.w3.org/2000/svg%22 viewBox=%220 0 100 100%22><text y=%22.9em%22 font-size=%2290%22>📣</text></svg>">'
        "</head>"
        '<body style="margin:0;background:#f3f4f6;font-family:-apple-system,BlinkMacSystemFont,'
        "'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1f2937;\">"
        '<div style="max-width:960px;margin:0 auto;padding:24px;">'
        '<h1 style="font-size:20px;margin:0 0 4px 0;">Weekly mailer</h1>'
        '<p style="color:#6b7280;font-size:13px;margin:0 0 16px 0;">Tick the orders to include, '
        "save, and the preview below updates. Nothing is sent from this page yet.</p>"
        '<button type="button" id="save-sel" style="margin:0 0 12px 0;padding:8px 18px;'
        "border:1px solid #d1d5db;background:#ffffff;color:#374151;font-size:14px;font-weight:500;"
        'border-radius:6px;cursor:pointer;font-family:inherit;">Save selection &amp; update preview</button>'
        '<button type="button" id="clear-sel" style="margin:0 0 12px 10px;padding:8px 18px;'
        "border:1px solid #d1d5db;background:#ffffff;color:#374151;font-size:14px;font-weight:500;"
        'border-radius:6px;cursor:pointer;font-family:inherit;">Clear all</button>'
        '<button type="button" id="test-send" style="margin:0 0 12px 10px;padding:8px 18px;'
        "border:1px solid #3d5a73;background:#3d5a73;color:#ffffff;font-size:14px;font-weight:600;"
        'border-radius:6px;cursor:pointer;font-family:inherit;">Send test to cgracia@rainmakersecurities.com</button>'
        '<div style="margin:0 0 12px 0;">'
        '<input type="text" id="send-subject" value="Weekly Pre-IPO secondary transactions: " '
        'style="padding:8px 10px;border:1px solid #d1d5db;border-radius:6px;font-size:14px;'
        'font-family:inherit;width:420px;max-width:100%;">'
        '<input type="text" id="send-limit" inputmode="numeric" placeholder="Limit (blank = all)" '
        'style="margin-left:8px;padding:8px 10px;border:1px solid #d1d5db;border-radius:6px;'
        'font-size:14px;font-family:inherit;width:140px;">'
        '<button type="button" id="send-all" style="margin-left:8px;padding:8px 18px;'
        "border:1px solid #b91c1c;background:#b91c1c;color:#ffffff;font-size:14px;font-weight:700;"
        'border-radius:6px;cursor:pointer;font-family:inherit;">Send to all recipients</button>'
        "</div>"
        + _send_lock_status_html(s3) +
        '<div style="margin:0 0 12px 0;">'
        '<label for="send-note" style="display:block;font-size:13px;color:#374151;margin:0 0 4px 0;">'
        "Note above the deal list (optional)</label>"
        '<textarea id="send-note" rows="4" style="padding:8px 10px;border:1px solid #d1d5db;'
        'border-radius:6px;font-size:14px;font-family:inherit;width:700px;max-width:100%;'
        'box-sizing:border-box;">' + escape(note) + "</textarea>"
        "</div>"
        '<div style="display:flex;gap:24px;flex-wrap:wrap;background:#ffffff;border:1px solid #e5e7eb;'
        'border-radius:6px;padding:16px;margin-bottom:24px;">'
        + _mailer_composer_column("Sell orders (" + str(len(sells_all)) + ")", sells_all, selected,
                                  _mailer_seller_firms(sells_all))
        + _mailer_bid_column(_mailer_live_bids(buys_all), selected)
        + _mailer_buy_co_column("Buy interest (" + str(len(buy_cos)) + " companies)", buy_cos, selected)
        + "</div>"
        '<p style="color:#6b7280;font-size:13px;margin:0 0 8px 0;">Preview as recipient &middot; '
        + str(len(sells)) + " sell / " + str(len(bids)) + " live bids / "
        + str(len(buys)) + " buy interest selected</p>"
        '<div style="background:#ffffff;border:1px solid #e5e7eb;border-radius:6px;">'
        + email_html + "</div></div>"
        + MAILER_COMPOSER_SCRIPT
        + "</body></html>"
    )
    return {
        "statusCode": 200,
        "headers": {"Content-Type": "text/html; charset=utf-8"},
        "body": html,
    }


# ── Restricted issuers list ───────────────────────────────────────────────
# Single source of truth for RMS-restricted companies (Pipeline company field
# "RMS Restricted" = "Restricted"). Other repos read restricted-issuers.json.
RESTRICTED_KEY = "restricted-issuers.json"
RESTRICTED_FIELD_ID = 4011458
RESTRICTED_OPTION_ID = 7217010
RESTRICTED_MIN_COMPANIES = 5000
PIPELINE_COMPANY_URL = "https://app.pipelinecrm.com/companies/{}"
_RESTRICTED_LABEL = "custom_label_" + str(RESTRICTED_FIELD_ID)


def _restricted_value_flagged(val):
    """True if a custom_label_4011458 value includes the Restricted option."""
    if val is None:
        return False
    vals = val if isinstance(val, (list, tuple)) else [val]
    return any(str(v).strip() == str(RESTRICTED_OPTION_ID) for v in vals)


def _company_is_restricted(company):
    cf = company.get("custom_fields") if isinstance(company, dict) else None
    if not isinstance(cf, dict):
        return False
    return _restricted_value_flagged(cf.get(_RESTRICTED_LABEL))


def _scan_companies_stream(fileobj):
    """Stream companies.json; return (last_updated, scanned_count, restricted list).

    Only id, name and the RMS Restricted field are kept per company, so memory
    stays flat regardless of file size.
    """
    import ijson

    field_prefix = "companies.item.custom_fields." + _RESTRICTED_LABEL
    last_updated = None
    scanned = 0
    restricted = []
    cur = None
    for prefix, ev, value in ijson.parse(fileobj, use_float=True):
        if prefix == "last_updated" and ev not in ("start_map", "start_array", "end_map", "end_array", "map_key"):
            last_updated = value
        elif prefix == "companies.item":
            if ev == "start_map":
                cur = {"id": None, "name": None, "flag": None}
            elif ev == "end_map" and cur is not None:
                scanned += 1
                if _restricted_value_flagged(cur["flag"]):
                    cid = cur["id"]
                    restricted.append({"id": int(cid) if isinstance(cid, (int, float)) else cid,
                                       "name": cur["name"]})
                cur = None
        elif cur is None:
            continue
        elif prefix == "companies.item.id" and ev in ("number", "string"):
            cur["id"] = value
        elif prefix == "companies.item.name" and ev == "string":
            cur["name"] = value
        elif prefix == field_prefix:
            if ev == "start_array":
                cur["flag"] = []
            elif ev in ("number", "string"):
                cur["flag"] = value
        elif prefix == field_prefix + ".item" and ev in ("number", "string"):
            if isinstance(cur["flag"], list):
                cur["flag"].append(value)
    return last_updated, scanned, restricted


def build_restricted():
    """Rebuild s3://full-pipeline-cache/restricted-issuers.json from companies.json.

    Never writes on a missing/unparseable file or a short scan, so a good list
    is never replaced by an empty or partial one.
    """
    s3 = boto3.client("s3", region_name=S3_REGION)
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key="companies.json")["Body"]
    except Exception as e:
        reason = f"companies.json unavailable: {e}"
        print(f"ERROR build_restricted: {reason}")
        return {"ok": False, "reason": reason}
    try:
        last_updated, scanned, restricted = _scan_companies_stream(body)
    except Exception as e:
        reason = f"companies.json unparseable: {type(e).__name__}: {e}"
        print(f"ERROR build_restricted: {reason}")
        return {"ok": False, "reason": reason}
    finally:
        try:
            body.close()
        except Exception:
            pass
    if scanned < RESTRICTED_MIN_COMPANIES:
        reason = (f"only {scanned} company records scanned "
                  f"(minimum {RESTRICTED_MIN_COMPANIES}); not writing")
        print(f"ERROR build_restricted: {reason}")
        return {"ok": False, "reason": reason, "company_count_scanned": scanned}
    doc = {
        "built_at": datetime.now(timezone.utc).isoformat(),
        "source_last_updated": last_updated,
        "company_count_scanned": scanned,
        "field_id": RESTRICTED_FIELD_ID,
        "option_id": RESTRICTED_OPTION_ID,
        "companies": restricted,
    }
    s3.put_object(Bucket=S3_BUCKET, Key=RESTRICTED_KEY,
                  Body=json.dumps(doc, ensure_ascii=False).encode("utf-8"),
                  ContentType="application/json")
    print(f"build_restricted: scanned={scanned} restricted={len(restricted)}")
    return {"ok": True, "built_at": doc["built_at"], "company_count_scanned": scanned,
            "restricted_count": len(restricted)}


# Refreshed hourly by an EventBridge schedule ({"action": "build_restricted"}) and, as a
# backup, by the daily brief run. Chad is emailed when a company is added or removed, when
# the daily refresh fails, or when an hourly schedule that was running has stopped.
RESTRICTED_HOURLY_KEY = "restricted-refresh.json"
RESTRICTED_STALE_AFTER = 8 * 3600


def _restricted_mail(subject, text, ses=None):
    try:
        (ses or boto3.client("ses", region_name=SES_REGION)).send_email(
            Source=FROM_ADDR, Destination={"ToAddresses": TO_ADDRS},
            Message={"Subject": {"Data": subject, "Charset": "UTF-8"},
                     "Body": {"Text": {"Data": text, "Charset": "UTF-8"}}})
    except Exception as e:
        print(f"restricted: notice email failed ({type(e).__name__})")


def refresh_restricted(daily=False, s3=None, ses=None, now=None, mark=True):
    """Rebuild the restricted list and email Chad what changed. Never raises."""
    now = time.time() if now is None else now
    hourly = None
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        if daily:
            hourly = _daq_ts(_daq_read(s3, RESTRICTED_HOURLY_KEY).get("at"))
        elif mark:
            try:
                _daq_write(s3, RESTRICTED_HOURLY_KEY,
                           {"at": datetime.fromtimestamp(now, timezone.utc).isoformat()})
            except Exception as e:
                print(f"restricted: hourly marker not saved ({type(e).__name__})")
        old = _daq_read(s3, RESTRICTED_KEY)
        res = build_restricted()
        if res.get("ok"):
            new = _daq_read(s3, RESTRICTED_KEY)
            before = {str(c.get("id")): str(c.get("name") or c.get("id")) for c in old.get("companies") or []}
            after = {str(c.get("id")): str(c.get("name") or c.get("id")) for c in new.get("companies") or []}
            added = [after[i] for i in after if i not in before]
            gone = [before[i] for i in before if i not in after]
            if old and (added or gone):
                lines = ([f"Now restricted: {', '.join(added)}"] if added else []) + (
                    [f"No longer restricted: {', '.join(gone)}"] if gone else [])
                _restricted_mail("Restricted list updated: " + ", ".join(added + gone),
                                 "\n".join(lines) + "\n\nFull list: " + (", ".join(after.values()) or "none")
                                 + "\n\nThis follows the RMS Restricted field on the company in Pipeline.\n", ses)
    except Exception as e:
        print(f"ERROR refresh_restricted: {type(e).__name__}")
        res = {"ok": False, "reason": type(e).__name__}
    if daily:
        if not res.get("ok"):
            _restricted_mail("Restricted list could not be refreshed",
                             f"This morning's refresh failed: {res.get('reason')}\nThe previous list is still in use.\n", ses)
        elif hourly is not None and now - hourly > RESTRICTED_STALE_AFTER:
            _restricted_mail("Restricted list: the hourly refresh has stopped",
                             "This morning's run brought the list up to date, but new restrictions will take up to a "
                             "day until the AWS schedule daily-brief-build-restricted is running again.\n", ses)
    return res


CLICKS_PAGE_MAX = 2000
PIPELINE_PERSON_LINK = "https://app.pipelinecrm.com/people/{}"
PIPELINE_DEAL_LINK = "https://app.pipelinecrm.com/deals/{}"


def _kyiv_tz():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("Europe/Kyiv"), "Kyiv"
    except Exception:
        return timezone(timedelta(hours=2)), "Kyiv (UTC+2)"


def _render_clicks_page(params):
    """Read-only ?view=clicks: one UTC day of click-log records, newest first."""
    key = params.get("key") or ""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    day = (params.get("date") or "").strip() or today
    try:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            raise ValueError(day)
        datetime.strptime(day, "%Y-%m-%d")
    except ValueError:
        return {"statusCode": 400, "headers": {"Content-Type": "text/plain"},
                "body": "Bad date: use YYYY-MM-DD"}
    pid_filter = (params.get("pid") or "").strip()
    if pid_filter and not pid_filter.isdigit():
        return {"statusCode": 400, "headers": {"Content-Type": "text/plain"},
                "body": "Bad pid: digits only"}

    s3 = boto3.client("s3", region_name=S3_REGION)
    prefix = _CLICK_LOG_PREFIX + day + "/"
    keys, token = [], None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        keys.extend(o["Key"] for o in resp.get("Contents") or [])
        token = resp.get("NextContinuationToken") if resp.get("IsTruncated") else None
        if not token:
            break
    if pid_filter:
        keys = [k for k in keys if k.endswith("-" + pid_filter + ".json")]
    # Key names are HHMMSSffffff-<pid>.json: name order is time order. Cap before reading.
    keys.sort(key=lambda k: k.rsplit("/", 1)[-1], reverse=True)
    total_keys = len(keys)
    keys = keys[:CLICKS_PAGE_MAX]

    def _read(k):
        try:
            rec = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=k)["Body"].read())
            return rec if isinstance(rec, dict) else None
        except Exception:
            return None
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_read, keys))
    recs = [r for r in results if r is not None]
    skipped = len(results) - len(recs)

    access_ok = True
    try:
        pd_people = (_fetch_json(s3, PD_ACCESS_KEY) or {}).get("people") or {}
        if not isinstance(pd_people, dict):
            raise ValueError("people is not an object")
    except Exception:
        pd_people, access_ok = {}, False

    def _is_intermediary(pid):
        info = pd_people.get(str(pid))
        return isinstance(info, dict) and info.get("intermediary") is True

    kyiv, kyiv_label = _kyiv_tz()
    td = 'style="padding:4px 10px 4px 0; vertical-align:top; white-space:nowrap;"'
    link = 'style="color:#2563eb; text-decoration:none;"'
    n_human = n_scanner = n_inter_human = 0
    rows = []
    for r in recs:
        verdict = str(r.get("verdict") or "")
        inter = _is_intermediary(r.get("pid"))
        n_human += verdict == "human"
        n_scanner += verdict == "scanner"
        n_inter_human += verdict == "human" and inter
        ts_raw = str(r.get("ts") or "")
        try:
            ts = datetime.fromisoformat(ts_raw)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            utc_s = ts.astimezone(timezone.utc).strftime("%H:%M:%S")
            k = ts.astimezone(kyiv)
            kyiv_s = k.strftime("%H:%M:%S") + ("" if k.strftime("%Y-%m-%d") == day else k.strftime(" (%m-%d)"))
        except (ValueError, TypeError):
            utc_s, kyiv_s = ts_raw, ""
        pid, did = r.get("pid"), r.get("did")
        pid_html = ('<a href="' + escape(PIPELINE_PERSON_LINK.format(pid), quote=True)
                    + '" target="_blank" rel="noopener" ' + link + '>' + escape(str(pid)) + '</a>'
                    if pid not in (None, "") else "")
        if inter:
            pid_html += (' <span style="font-size:11px; color:#7c3aed; border:1px solid #c4b5fd; '
                         'border-radius:4px; padding:0 4px;">Intermediary</span>')
        did_html = ('<a href="' + escape(PIPELINE_DEAL_LINK.format(did), quote=True)
                    + '" target="_blank" rel="noopener" ' + link + '>' + escape(str(did)) + '</a>'
                    if did not in (None, "") else '<span style="color:#6b7280;">company link</span>')
        ua = str(r.get("ua") or "")
        secs = r.get("secs_since_send")
        vcolor = "#15803d" if verdict == "human" else ("#b91c1c" if verdict == "scanner" else "#374151")
        rows.append(
            "<tr>"
            f"<td {td}>{escape(utc_s)}</td><td {td}>{escape(kyiv_s)}</td>"
            f"<td {td}>{pid_html}</td><td {td}>{did_html}</td>"
            f'<td {td}><span style="color:{vcolor}; font-weight:600;">{escape(verdict)}</span></td>'
            f"<td {td}>{escape(str(r.get('reason') or ''))}</td>"
            f"<td {td}>{escape('' if secs is None else str(secs))}</td>"
            '<td style="padding:4px 10px 4px 0; vertical-align:top;">' + escape(str(r.get("org") or "")) + "</td>"
            '<td style="padding:4px 0; vertical-align:top;" title="' + escape(ua, quote=True) + '">'
            + escape(ua[:60]) + "</td></tr>")

    summary = (f"{len(recs)} clicks &middot; {n_human} human &middot; {n_scanner} scanner"
               f" &middot; {n_inter_human} intermediary human")
    if skipped:
        summary += f" &middot; {skipped} skipped (unreadable)"
    notes = ""
    if total_keys > CLICKS_PAGE_MAX:
        notes += (f'<p style="color:#b45309; font-size:13px; margin:0 0 8px 0;">Showing the newest '
                  f'{CLICKS_PAGE_MAX:,} of {total_keys:,} clicks.</p>')
    if not access_ok:
        notes += ('<p style="color:#6b7280; font-size:13px; margin:0 0 8px 0;">Partner Desk '
                  'access.json could not be read; intermediary tags are not shown.</p>')
    form = (
        '<form method="get" style="margin:0 0 14px 0; font-size:14px;">'
        '<input type="hidden" name="view" value="clicks">'
        '<input type="hidden" name="key" value="' + escape(key, quote=True) + '">'
        '<label>Date (UTC) <input type="date" name="date" value="' + escape(day, quote=True) + '"></label> '
        '<label style="margin-left:10px;">Person id <input type="text" name="pid" size="10" value="'
        + escape(pid_filter, quote=True) + '"></label> '
        '<button type="submit">Show</button>'
        + (' <a href="?view=clicks&key=' + escape(quote(key, safe=""), quote=True) + '&date='
           + escape(day, quote=True) + '" ' + link + '>clear pid</a>' if pid_filter else "")
        + '</form>')
    th = 'style="text-align:left; padding:4px 10px 4px 0;"'
    table = (
        '<table style="font-size:13px; border-collapse:collapse;">'
        f"<tr><th {th}>UTC</th><th {th}>{escape(kyiv_label)}</th><th {th}>Person</th>"
        f"<th {th}>Deal</th><th {th}>Verdict</th><th {th}>Reason</th><th {th}>Secs since send</th>"
        f"<th {th}>Org</th><th {th}>User agent</th></tr>"
        + ("".join(rows) or '<tr><td colspan="9" style="padding:4px 0; color:#6b7280;">No clicks.</td></tr>')
        + "</table>")
    html = (
        '<!doctype html><html><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>Clicks</title>'
        f'<link rel="stylesheet" href="{escape(MASTER_CSS_URL, quote=True)}"></head>'
        f'<body style="{BODY_STYLE}"><div style="max-width:1400px; margin:0 auto; padding:24px;">'
        f'<h1 style="{H1_STYLE}">Clicks &mdash; {escape(day)}'
        + (f" &middot; person {escape(pid_filter)}" if pid_filter else "") + '</h1>'
        + form
        + f'<p style="font-size:14px; margin:0 0 8px 0;"><b>{summary}</b></p>'
        + notes + table + '</div></body></html>')
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8"},
            "body": html}


def _render_restricted_page(params):
    key = params.get("key") or ""
    page_url = "?view=restricted&key=" + quote(key, safe="")
    result_html = ""
    if params.get("rebuild") == "1":
        try:
            res = build_restricted()
        except Exception as e:
            res = {"ok": False, "reason": f"{type(e).__name__}: {e}"}
        color = "#15803d" if res.get("ok") else "#b91c1c"
        result_html = (f'<div style="border:1px solid {color}; color:{color}; border-radius:8px; '
                       'padding:10px 14px; margin:0 0 16px 0; font-size:14px;">'
                       '<b>Rebuild ' + ("succeeded" if res.get("ok") else "failed") + ':</b> '
                       + escape(json.dumps(res, default=str)) + '</div>')
    doc, load_err = None, ""
    try:
        obj = boto3.client("s3", region_name=S3_REGION).get_object(Bucket=S3_BUCKET, Key=RESTRICTED_KEY)
        doc = json.loads(obj["Body"].read())
    except Exception as e:
        load_err = f"{type(e).__name__}: {e}"
    if doc is None:
        info_html = ('<p style="color:#b91c1c;">No restricted-issuers.json yet ('
                     + escape(load_err) + '). Use Rebuild now.</p>')
    else:
        rows = "".join(
            '<tr><td style="padding:4px 12px 4px 0;">' + escape(str(c.get("id"))) + '</td>'
            '<td style="padding:4px 0;"><a href="'
            + escape(PIPELINE_COMPANY_URL.format(c.get("id")), quote=True)
            + '" target="_blank" rel="noopener" style="color:#2563eb; text-decoration:none;">'
            + escape(str(c.get("name") or "")) + '</a></td></tr>'
            for c in (doc.get("companies") or []))
        info_html = (
            '<table style="font-size:14px; margin:0 0 16px 0;">'
            '<tr><td style="padding:2px 12px 2px 0; color:#6b7280;">built_at</td><td>'
            + escape(str(doc.get("built_at"))) + '</td></tr>'
            '<tr><td style="padding:2px 12px 2px 0; color:#6b7280;">source_last_updated</td><td>'
            + escape(str(doc.get("source_last_updated"))) + '</td></tr>'
            '<tr><td style="padding:2px 12px 2px 0; color:#6b7280;">company_count_scanned</td><td>'
            + escape(str(doc.get("company_count_scanned"))) + '</td></tr>'
            '<tr><td style="padding:2px 12px 2px 0; color:#6b7280;">restricted</td><td>'
            + str(len(doc.get("companies") or [])) + '</td></tr></table>'
            '<table style="font-size:14px; border-collapse:collapse;">'
            '<tr><th style="text-align:left; padding:4px 12px 4px 0;">ID</th>'
            '<th style="text-align:left; padding:4px 0;">Company</th></tr>'
            + (rows or '<tr><td colspan="2" style="padding:4px 0; color:#6b7280;">None flagged.</td></tr>')
            + '</table>')
    html = (
        '<!doctype html><html><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>Restricted issuers</title>'
        f'<link rel="stylesheet" href="{escape(MASTER_CSS_URL, quote=True)}"></head>'
        f'<body style="{BODY_STYLE}"><div style="{CONTAINER_STYLE}">'
        f'<h1 style="{H1_STYLE}">Restricted issuers</h1>'
        + result_html + info_html
        + '<p style="margin:20px 0 0 0;"><a href="' + escape(page_url + "&rebuild=1", quote=True)
        + '" style="display:inline-block; padding:8px 14px; border-radius:6px; background:#2563eb; '
        'color:#ffffff; text-decoration:none; font-size:14px; font-weight:600;">Rebuild now</a></p>'
        '</div></body></html>')
    return {"statusCode": 200,
            "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"},
            "body": html}


# ── Partner Desk ──────────────────────────────────────────────────────────
# access.json is the Partner Desk's view of who is an intermediary / referral;
# the shared secret signs the ?gp= handoff on mailer clicks to trades deal pages.
PD_ACCESS_KEY = "partner-desk/access.json"
PD_SECRET_BUCKET = "pipeline-token"
PD_SECRET_KEY = "partner-desk-secret.json"
PD_HANDOFF_DAYS = 30
CF_PARTNER_DESK_RESPONSE = "custom_label_4011837"
PD_INTERMEDIARY_TT = {6577160, 6888332, 6888333}  # Co-Broker, Foreign Finder, Other
PD_REFERRAL_CLIENT = 7218570
REFERRAL_LOCKED = {7218526, 7218570}  # Referral – Registered, Referral – Client
PD_RESPONSE_LABELS = {
    7218523: "Investor",
    7218524: "Not interested",
    7218525: "Referral – Interested",
    7218526: "Referral – Registered",
    7218527: "Partner – Interested",
    7218528: "Partner – Registered",
    7218570: "Referral – Client",
    7218529: "Revoked",
}
TRADES_DEAL_PREFIX = "https://trades.graciagroup.com/deal/"
_PD_SECRET = None


def _pd_norm_name(name):
    return str(name or "").strip().rstrip("$#").strip().lower()


def _pd_person_emails(p):
    """Every value under any top-level key containing "email", lowercased, stripped, deduped."""
    out = []

    def _add(v):
        if isinstance(v, dict):
            v = v.get("address") or v.get("email") or v.get("value")
        if isinstance(v, str):
            e = v.strip().lower()
            if e and e not in out:
                out.append(e)

    for k, v in (p or {}).items():
        if "email" not in str(k).lower():
            continue
        for item in (v if isinstance(v, list) else [v]):
            _add(item)
    return out


def _pd_buy_entry_names(s3, needed_ids=(), jwt=None):
    """{Buying dropdown entry id: name} from agent-data.json security_ids, topped up
    from the live field-3322093 labels when any needed id is missing."""
    names = {}
    try:
        agent_data = json.loads(s3.get_object(Bucket="pipeline-token", Key="agent-data.json")["Body"].read())
        for nm, v in (agent_data.get("security_ids") or {}).items():
            if isinstance(v, dict) and v.get("b"):
                names[int(v["b"])] = nm
    except Exception as e:
        print(f"pd access: agent-data.json security_ids unavailable: {e}")
    if any(i not in names for i in needed_ids):
        try:
            labels_res = call_pipeline_api(
                "GET", "/admin/custom_field_labels.json?conditions[entity_type]=person",
                jwt=jwt or get_jwt())
            body_l = labels_res.get("data") or {}
            labels = (body_l.get("custom_field_labels") or body_l.get("entries")
                      or body_l.get("data") or []) if isinstance(body_l, dict) else body_l
            for label in labels:
                if isinstance(label, dict) and label.get("id") == 3322093:
                    for ent in (label.get("custom_field_label_dropdown_entries") or []):
                        nm, eid = ent.get("name"), ent.get("id")
                        if nm and eid:
                            names[int(eid)] = nm
                    break
        except Exception as e:
            print(f"pd access: live Buying label fetch failed: {e}")
    return names


def _pd_access_rows(people, entry_names):
    rows = {}
    for p in people:
        pid = _normalize_id(p.get("id"))
        if pid is None:
            continue
        tt = _cf_option_id(p, CF_TRANSACTOR_TYPE)
        pd = _cf_option_id(p, CF_PARTNER_DESK_RESPONSE)
        intermediary = tt in PD_INTERMEDIARY_TT
        if not intermediary and pd is None:
            continue
        buying = []
        for eid in sorted(_cf_option_ids(p, CF_PERSON_BUY_INTERESTS)):
            nm = _pd_norm_name(entry_names.get(eid))
            if nm and nm not in buying:
                buying.append(nm)
        rows[str(pid)] = {"tt": tt, "pd": pd, "intermediary": intermediary,
                          "buying": buying, "emails": _pd_person_emails(p)}
    return rows


def build_partner_desk_access(s3):
    """Rebuild s3://full-pipeline-cache/partner-desk/access.json from people.json.
    Fail-soft: any error is logged and the previous file is left in place."""
    try:
        people = (_fetch_json(s3, "people.json") or {}).get("people", []) or []
        if not people:
            raise RuntimeError("people.json has no people")
        needed = set()
        for p in people:
            if (_cf_option_id(p, CF_TRANSACTOR_TYPE) in PD_INTERMEDIARY_TT
                    or _cf_option_id(p, CF_PARTNER_DESK_RESPONSE) is not None):
                needed |= _cf_option_ids(p, CF_PERSON_BUY_INTERESTS)
        rows = _pd_access_rows(people, _pd_buy_entry_names(s3, needed))
        doc = {"built_at": datetime.now(timezone.utc).isoformat(), "people": rows}
        s3.put_object(Bucket=S3_BUCKET, Key=PD_ACCESS_KEY,
                      Body=json.dumps(doc, ensure_ascii=False).encode("utf-8"),
                      ContentType="application/json")
        pd_counts = {}
        for r in rows.values():
            if r["pd"] is not None:
                pd_counts[r["pd"]] = pd_counts.get(r["pd"], 0) + 1
        res = {"ok": True, "built_at": doc["built_at"], "total": len(rows),
               "intermediaries": sum(1 for r in rows.values() if r["intermediary"]),
               "pd_counts": pd_counts}
        print(f"build_partner_desk_access: {json.dumps(res, default=str)}")
        return res
    except Exception as e:
        print(f"ERROR build_partner_desk_access (previous file kept): {type(e).__name__}: {e}")
        return {"ok": False, "reason": f"{type(e).__name__}: {e}"}


def _render_pd_access_rebuild():
    s3 = boto3.client("s3", region_name=S3_REGION)
    res = build_partner_desk_access(s3)
    if res.get("ok"):
        pd_counts = res.get("pd_counts") or {}
        lines = ("<li>" + escape(lbl) + " (" + str(oid) + "): " + str(pd_counts.get(oid, 0)) + "</li>"
                 for oid, lbl in PD_RESPONSE_LABELS.items())
        other = sum(n for oid, n in pd_counts.items() if oid not in PD_RESPONSE_LABELS)
        body = ("<p>Rebuilt " + escape(str(res.get("built_at"))) + "</p>"
                "<p>Total rows: " + str(res["total"]) + "<br>Intermediaries: " + str(res["intermediaries"]) + "</p>"
                "<p>Partner Desk Response:</p><ul>" + "".join(lines)
                + ("<li>Other option ids: " + str(other) + "</li>" if other else "") + "</ul>")
    else:
        body = "<p>Rebuild failed; previous file kept.</p><p>" + escape(str(res.get("reason"))) + "</p>"
    try:
        _, sec_status = _pd_secret_ensure(s3)
    except Exception as e:
        sec_status = "FAIL (" + type(e).__name__ + ": " + str(e)[:200] + ")"
    body += "<p>Partner Desk secret: " + escape(sec_status) + "</p>"
    return {"statusCode": 200 if res.get("ok") else 500,
            "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"},
            "body": ('<!doctype html><html><head><meta charset="utf-8"><title>Partner Desk access</title>'
                     "</head><body><h1>Partner Desk access</h1>" + body + "</body></html>")}


def _pd_s3_err(e):
    """(error code, HTTP status) for a boto ClientError, falling back to the message text."""
    resp = getattr(e, "response", None) or {}
    code = str((resp.get("Error") or {}).get("Code") or "")
    status = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    msg = str(e)
    if not code:
        for c in ("NoSuchKey", "PreconditionFailed", "ConditionalRequestConflict", "AccessDenied"):
            if c in msg:
                code = c
                break
    if status is None:
        status = 404 if ("Not Found" in msg or "404" in msg) else 412 if "412" in msg else None
    return code, status


def _pd_secret_read(s3):
    """Stored secret, or None if the file does not exist. Any other error raises."""
    try:
        obj = s3.get_object(Bucket=PD_SECRET_BUCKET, Key=PD_SECRET_KEY)
    except Exception as e:
        code, status = _pd_s3_err(e)
        if code in ("NoSuchKey", "404", "NotFound") or status == 404:
            return None
        raise
    secret = str(json.loads(obj["Body"].read()).get("secret") or "")
    if not secret:
        # File exists but holds no secret: never overwrite it; fail loudly instead.
        raise RuntimeError("partner-desk-secret.json exists but has no secret")
    return secret


def _pd_secret_ensure(s3):
    """(secret, "existed" | "created"). Creates the file only if absent (IfNoneMatch='*');
    never overwrites. On a 412/409 race, re-reads and uses the stored secret."""
    global _PD_SECRET
    if _PD_SECRET:
        return _PD_SECRET, "existed"
    secret = _pd_secret_read(s3)
    status = "existed"
    if secret is None:
        new = secrets.token_hex(32)
        try:
            s3.put_object(Bucket=PD_SECRET_BUCKET, Key=PD_SECRET_KEY,
                          Body=json.dumps({"secret": new}).encode("utf-8"),
                          ContentType="application/json", IfNoneMatch="*")
            secret, status = new, "created"
        except Exception as e:
            code, http = _pd_s3_err(e)
            if code not in ("PreconditionFailed", "ConditionalRequestConflict") and http not in (412, 409):
                raise
            secret = _pd_secret_read(s3)
            if secret is None:
                raise RuntimeError("secret create lost a race but the file is still missing")
    _PD_SECRET = secret
    return secret, status


def _pd_secret(s3):
    return _pd_secret_ensure(s3)[0]


def _pd_handoff(pid):
    exp = int(datetime.now(timezone.utc).timestamp()) + PD_HANDOFF_DAYS * 86400
    secret = _pd_secret(boto3.client("s3", region_name=S3_REGION))
    sig = hmac.new(secret.encode("utf-8"), f"{pid}|{exp}".encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{pid}.{exp}.{sig}"


PD_DESK_URL = "https://trades.graciagroup.com/?view=partner-desk"
PD_ACCESS_TTL = 15 * 60
PD_GATE_EXEMPT = {7218523, 7218528}  # Investor, Partner – Registered
_PD_ACCESS_CACHE = {"people": None, "at": 0.0}


def _pd_gated(pid):
    """True when access.json marks pid as an intermediary whose pd is not Investor or
    Partner – Registered. Unreadable file or unknown pid -> False (not gated)."""
    now = datetime.now(timezone.utc).timestamp()
    people = _PD_ACCESS_CACHE["people"]
    if people is None or now - _PD_ACCESS_CACHE["at"] >= PD_ACCESS_TTL:
        try:
            obj = boto3.client("s3", region_name=S3_REGION).get_object(Bucket=S3_BUCKET, Key=PD_ACCESS_KEY)
            doc = json.loads(obj["Body"].read())
            people = doc.get("people") if isinstance(doc, dict) else None
            if not isinstance(people, dict):
                raise ValueError("no people map")
            _PD_ACCESS_CACHE.update({"people": people, "at": now})
        except Exception as e:
            print(f"pd gate: access.json unreadable, not gating pid={pid}: {e}")
            return False
    r = people.get(str(pid))
    return (isinstance(r, dict) and r.get("intermediary") is True
            and _normalize_id(r.get("pd")) not in PD_GATE_EXEMPT)


def _pd_desk_url(pid):
    """Partner Desk URL with a gp handoff; without gp if the handoff fails."""
    try:
        return PD_DESK_URL + "&gp=" + _pd_handoff(pid)
    except Exception as e:
        print(f"pd gate: gp handoff failed pid={pid}: {e}")
        return PD_DESK_URL


def _pd_referral_client_emails(s3):
    """Emails of every pd == Referral – Client person in access.json. Raises if the file
    can't be read, so callers abort the send rather than risk mailing a referred client."""
    obj = s3.get_object(Bucket=S3_BUCKET, Key=PD_ACCESS_KEY)
    doc = json.loads(obj["Body"].read())
    people = doc.get("people") if isinstance(doc, dict) else None
    if not isinstance(people, dict):
        raise RuntimeError("access.json has no people map")
    out = set()
    for r in people.values():
        if isinstance(r, dict) and _normalize_id(r.get("pd")) == PD_REFERRAL_CLIENT:
            out |= {str(e).strip().lower() for e in (r.get("emails") or []) if str(e).strip()}
    return out


def _pd_abort_send(kind, err):
    msg = (kind + " send ABORTED — nothing was sent and nothing was written.\n\n"
           "partner-desk/access.json could not be read, so Referral – Client recipients "
           "could not be excluded.\n\nError: " + err + "\n\nRebuild it via ?view=pd-access-rebuild, then resend.\n")
    print(f"{kind} send aborted: {err}")
    try:
        boto3.client("ses", region_name=SES_REGION).send_email(
            Source=FROM_ADDR,
            Destination={"ToAddresses": TO_ADDRS},
            Message={"Subject": {"Data": kind + " send ABORTED: Partner Desk access file unreadable", "Charset": "UTF-8"},
                     "Body": {"Text": {"Data": msg, "Charset": "UTF-8"}}},
        )
    except Exception as e:
        print(f"{kind} abort notice failed: {e}")
    return {"statusCode": 500, "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"ok": False, "error": "aborted: partner-desk/access.json unreadable: " + err})}


PD_EVENT_ACTIONS = {"partner_desk", "iqf_individual", "iqf_entity", "leave"}
PD_IQF_ACTIONS = {"iqf_individual", "iqf_entity"}
PD_INVESTOR = 7218523
PD_PROMOTABLE = {None, 7218524, 7218525, 7218527}  # empty, Not interested, Referral/Partner – Interested
PD_EVENTS_PREFIX = "partner-desk/events/"
PD_EMAIL_DEDUPE_MS = 10 * 60 * 1000


def _pd_verify_handoff(s3, gp):
    """pid (int) if gp is a valid, unexpired pid.exp.sig token, else None."""
    parts = str(gp or "").split(".")
    if len(parts) != 3 or not parts[0].isdigit() or not parts[1].isdigit():
        return None
    pid, exp, sig = parts
    if int(exp) <= int(datetime.now(timezone.utc).timestamp()):
        return None
    secret = _pd_secret(s3)
    want = hmac.new(secret.encode("utf-8"), f"{pid}|{exp}".encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(sig, want):
        return None
    return int(pid)


def _pd_recently_emailed(s3, pid, action, now_ms):
    cutoff = now_ms - PD_EMAIL_DEDUPE_MS
    days = sorted({datetime.fromtimestamp(t / 1000, timezone.utc).strftime("%Y-%m-%d") for t in (cutoff, now_ms)})
    for day in days:
        prefix = PD_EVENTS_PREFIX + day + "/"
        resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix, StartAfter=prefix + str(cutoff))
        for obj in resp.get("Contents") or []:
            name = obj["Key"][len(prefix):]
            if not name.endswith("-" + str(pid) + ".json"):
                continue
            ev = _fetch_json(s3, obj["Key"]) or {}
            if ev.get("action") == action and ev.get("emailed") and int(ev.get("ts_ms") or 0) >= cutoff:
                return True
    return False


def _pd_access_set_pd(s3, person, pd, jwt=None):
    doc = _fetch_json(s3, PD_ACCESS_KEY)
    people = doc.setdefault("people", {})
    key = str(_normalize_id(person.get("id")))
    if key in people:
        people[key]["pd"] = pd
    else:
        people.update(_pd_access_rows(
            [person], _pd_buy_entry_names(s3, _cf_option_ids(person, CF_PERSON_BUY_INTERESTS), jwt)))
    s3.put_object(Bucket=S3_BUCKET, Key=PD_ACCESS_KEY,
                  Body=json.dumps(doc, ensure_ascii=False).encode("utf-8"),
                  ContentType="application/json")


def _handle_pd_event(event, method, meta):
    """POST ?view=pd-event from the trades deal page (sendBeacon). Authenticated by the gp token."""
    if method != "POST":
        return {"statusCode": 405, "body": ""}
    try:
        raw = event.get("body") or ""
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw).decode("utf-8")
        body = json.loads(raw or "{}")
        if not isinstance(body, dict):
            body = {}
    except Exception:
        body = {}
    try:
        s3 = boto3.client("s3", region_name=S3_REGION)
        pid = _pd_verify_handoff(s3, body.get("gp"))
    except Exception as e:
        print(f"pd-event verify failed: {e}")
        pid = None
    if pid is None:
        return {"statusCode": 403, "body": ""}
    action = str(body.get("action") or "")
    if action not in PD_EVENT_ACTIONS:
        return {"statusCode": 400, "body": ""}
    did = str(body.get("did") or "").strip()
    try:
        now = datetime.now(timezone.utc)
        now_ms = int(now.timestamp() * 1000)
        jwt = get_jwt()
        cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
        person = cur["data"] if cur.get("status") == 200 and isinstance(cur.get("data"), dict) else {}
        pd_before = _cf_option_id(person, CF_PARTNER_DESK_RESPONSE)
        pd_after, wrote = pd_before, False
        if action in PD_IQF_ACTIONS and person and pd_before in PD_PROMOTABLE:
            res = call_pipeline_api("PUT", f"/people/{pid}.json",
                                    {"person": {"custom_fields": {CF_PARTNER_DESK_RESPONSE: PD_INVESTOR}}},
                                    jwt=jwt)
            if res.get("status") == 200:
                wrote, pd_after = True, PD_INVESTOR
                try:
                    _pd_access_set_pd(s3, person, PD_INVESTOR, jwt)
                except Exception as e:
                    print(f"pd-event access.json update failed pid={pid}: {e}")
            else:
                print(f"pd-event PD write failed pid={pid}: {res.get('status')}")
        emailed = False
        try:
            dup = _pd_recently_emailed(s3, pid, action, now_ms)
        except Exception as e:
            print(f"pd-event dedupe check failed pid={pid}: {e}")
            dup = False
        if not dup:
            try:
                who = _person_full_name(person) or "Person " + str(pid)
                co_name = ""
                if did.isdigit():
                    deals = (_fetch_json(s3, "deals.json") or {}).get("deals", []) or []
                    deal = next((d for d in deals if _normalize_id(d.get("id")) == int(did)), None)
                    if deal:
                        co_name = _company_name(deal) or _deal_title(deal) or ""
                tt = _cf_option_id(person, CF_TRANSACTOR_TYPE)

                def _pd_lbl(v):
                    return "(empty)" if v is None else PD_RESPONSE_LABELS.get(v, str(v))

                alert = ("Name: " + who + "\n"
                         + "Email: " + (_person_email(person) or "") + "\n"
                         + "Transactor Type: " + (TRANSACTOR_TYPE_LABELS.get(tt, str(tt)) if tt else "(empty)") + "\n"
                         + "Action: " + action + "\n"
                         + "Deal: " + (did or "(none)") + (" — " + co_name if co_name else "") + "\n"
                         + "Partner Desk Response: " + _pd_lbl(pd_before) + " → " + _pd_lbl(pd_after)
                         + (" (written)" if wrote else "") + "\n\n"
                         + "Person: " + PIPELINE_PERSON_URL.format(pid) + "\n")
                boto3.client("ses", region_name=SES_REGION).send_email(
                    Source=FROM_ADDR,
                    Destination={"ToAddresses": TO_ADDRS},
                    Message={"Subject": {"Data": "Partner Desk pop-up: " + who + " — " + action, "Charset": "UTF-8"},
                             "Body": {"Text": {"Data": alert, "Charset": "UTF-8"}}},
                )
                emailed = True
            except Exception as e:
                print(f"pd-event alert failed pid={pid}: {e}")
        log = {"ts": now.isoformat(), "ts_ms": now_ms, "pid": pid, "action": action, "did": did,
               "pd_before": pd_before, "pd_after": pd_after, "wrote": wrote,
               "ip": (meta or {}).get("ip", ""), "ua": (meta or {}).get("ua", ""), "emailed": emailed}
        s3.put_object(Bucket=S3_BUCKET,
                      Key=PD_EVENTS_PREFIX + now.strftime("%Y-%m-%d") + "/" + str(now_ms) + "-" + str(pid) + ".json",
                      Body=json.dumps(log).encode("utf-8"), ContentType="application/json")
    except Exception as e:
        print(f"pd-event failed pid={pid} action={action}: {type(e).__name__}: {e}")
    return {"statusCode": 204, "body": ""}


# ── Deal access queue (deal gate) ─────────────────────────────────────────────
# trades writes s3://full-pipeline-cache/deal-gate/queue.json (self-confirmations and
# first signed-in gated visits). Chad approves or declines here (online page only):
#   Approve: Pipeline PUT Investor Level = Substantive FIRST; only on success add the
#            person to deal-gate/approved.json (trades / CRMDealDetails clear them for
#            3 h, until people-slim is rebuilt) and drop the queue item.
#   Decline: Investor Level = Hold when the person exists, drop the item, record the
#            email under "declined" (trades only re-queues it after a self-confirm).
# No email is ever sent to the person. Buttons are POST forms behind the page key.
DAQ_QUEUE_KEY = "deal-gate/queue.json"
DAQ_APPROVED_KEY = "deal-gate/approved.json"
DAQ_APPROVED_KEEP = 7 * 86400          # entries older than this are pruned on write
DAQ_SLIM_KEY = "syndicate-dash/people-slim.json"
DAQ_SLIM_TTL = 15 * 60
DAQ_IL_FIELD = "custom_label_3923758"
DAQ_IL_SUBSTANTIVE = 7162165
DAQ_IL_HOLD = 7161646
DAQ_IL_LABELS = {"6950561": "Unknown", "7161646": "Hold: Screen for Substantive",
                 "6950562": "Non-Accredited", "7162165": "Substantive",
                 "7223459": "Self-Confirmed Accredited", "6950563": "Accredited Investor",
                 "7209227": "Qualified Client", "6950564": "Qualified Purchaser"}
_daq_slim_cache = {"etag": None, "checked_at": 0.0, "by_email": None, "by_id": None}
DAQ_SITE = "https://trades.graciagroup.com"
# Same placeholder list as the deal gate (trades / CRMDealDetails DG_AD_PLACEHOLDER_NAMES).
DAQ_PLACEHOLDER_NAMES = frozenset({"", ".", "..", "...", "-", "--", "_", "?", "x", "n/a", "na", "none",
                                   "null", "unknown", "(unknown)", "unverified", "(unverified)", "tbd",
                                   "first", "last", "name", "first name", "last name"})
DAQ_ACCREDITED = {"yes": "Yes", "unsure": "Not sure"}
# Same rule as the deal gate: cleared ONLY Substantive / Accredited Investor / Qualified Client /
# Qualified Purchaser, and never while Hold or Non-Accredited is also set.
DAQ_IL_CLEARED = frozenset({"7162165", "6950563", "7209227", "6950564"})
DAQ_IL_NOT_CLEARED = frozenset({"7161646", "6950562"})
DAQ_ALREADY_CLEARED_MSG = "Nothing changed: this person already has access."
# Deal gate broker rule: these Transactor Types are hard-blocked (Partner Desk instead),
# unless Partner Desk Response is Partner – Registered (then they already have access).
DAQ_TRANSACTOR_FIELD = "custom_label_3759163"
DAQ_BROKER_TRANSACTOR_IDS = frozenset({"6577160", "6888332", "6888333"})
DAQ_PD_FIELD = "custom_label_4011837"
DAQ_PD_REGISTERED = "7218528"
DAQ_INTERMEDIARY_MSG = "Nothing changed: intermediaries get access through the Partner Desk."


def _daq_rec(pid, people):
    rec = people[1].get(str(pid)) if (pid and people) else None
    return rec if rec and len(rec) >= 5 else None


def _daq_partner_registered(pid, people):
    rec = _daq_rec(pid, people)
    return bool(rec) and DAQ_PD_REGISTERED in rec[4]


def _daq_is_broker(pid, people):
    """Hard-blocked by the deal gate's broker rule (and not Partner – Registered)."""
    rec = _daq_rec(pid, people)
    return bool(rec) and bool(rec[3] & DAQ_BROKER_TRANSACTOR_IDS) and DAQ_PD_REGISTERED not in rec[4]


def _daq_person_cleared(pid, people):
    """True when the snapshot says this person already clears the deal gate
    (verified Investor Level, or Partner – Registered)."""
    if not pid or not people:
        return False
    if _daq_partner_registered(pid, people):
        return True
    rec = people[1].get(str(pid))
    levels = set(rec[2]) if rec else set()
    return bool(levels & DAQ_IL_CLEARED) and not (levels & DAQ_IL_NOT_CLEARED)


def _daq_drop_items(s3, emails, why="already cleared"):
    """Silently remove queue items (no email, no Pipeline write, not 'declined')."""
    try:
        q = _daq_read(s3, DAQ_QUEUE_KEY)
        qi = q.get("items") if isinstance(q.get("items"), dict) else {}
        for e in emails:
            qi.pop(e, None)
        _daq_write(s3, DAQ_QUEUE_KEY, dict(q, items=qi,
                                           declined=q.get("declined") if isinstance(q.get("declined"), dict) else {}))
        print(f"access-queue: removed {len(emails)} item(s) {why}")
    except Exception as e:
        print(f"access-queue: cleared-item removal failed ({type(e).__name__})")
_DAQ_LINKEDIN_OK = re.compile(r"^https://www\.linkedin\.com/[A-Za-z0-9\-._~%/]*$")
_DAQ_DEAL_PATH = re.compile(r"^/deal/\d{1,15}$")
DAQ_APPROVED_SUBJECT = "Your access is approved"


def _daq_linkedin(url):
    """The stored LinkedIn URL only when it is still https://www.linkedin.com/... ; else ''."""
    url = str(url or "")
    return url if len(url) <= 200 and _DAQ_LINKEDIN_OK.match(url) else ""


def _daq_return_link(path):
    """https://trades.graciagroup.com + the saved /deal/<id> path or the grid; else the site root.
    Never carries a query string, token or key."""
    p = str(path or "").split("?", 1)[0].split("#", 1)[0].rstrip("/")
    if _DAQ_DEAL_PATH.match(p):
        return DAQ_SITE + p
    return DAQ_SITE + "/"


DAQ_INVITE_SUBJECT = "Access to Gracia Group deal terms"
DAQ_PARTNER_DESK_URL = "https://trades.graciagroup.com/?view=partner-desk"
DAQ_INVITE_DAYS = 30
DAQ_INVITE_SENT_MSG = "Invitation sent."
DAQ_INVITE_FAILED_MSG = "The invitation could not be sent."
DAQ_INVITE_REFUSED_MSG = "Nothing changed: only intermediaries in the queue can be invited."


def _daq_invite_first(pid, item, people):
    """Pipeline first name, else the form first name, else '' (greeting 'Hello,')."""
    rec = _daq_rec(pid, people)
    first = rec[5] if rec and len(rec) > 5 else ""
    if first and first.strip().lower() not in DAQ_PLACEHOLDER_NAMES:
        return first.strip()
    form = str((item or {}).get("first_name") or "").strip()
    return form if form and form.lower() not in DAQ_PLACEHOLDER_NAMES else ""


def _daq_invite_text(first):
    """(subject, body) of the Partner Desk invitation: the pop-up shows exactly this."""
    hello = f"Hi {first}," if first else "Hello,"
    return DAQ_INVITE_SUBJECT, (
        f"{hello}\n\nThanks for registering. Brokers, advisers and finders see our deal terms through "
        "the Partner Desk, where you can choose how you'd like to work with us:\n"
        f"{DAQ_PARTNER_DESK_URL}\n\nIf I can help with anything, just reply to this email.\n\nChad Gracia\n")


# "Ask for more info" bell on investor rows: one email asking for LinkedIn / accreditation
# details or the IQF, Weekly Newsletter set to Confirm when it is blank, then the row is
# parked under "Asked for more info" until the person asks again (last_at / details_at newer).
DAQ_ASK_SUBJECT = "Your request for access to deal terms"
DAQ_ASK_SENT_MSG = "Request for more information sent."
DAQ_ASK_FAILED_MSG = "The email could not be sent. Nothing changed."
DAQ_ASK_REFUSED_MSG = "Nothing changed: intermediaries get the Partner Desk invitation instead."
DAQ_NEWSLETTER_FIELD = "custom_label_3775335"
DAQ_NEWSLETTER_CONFIRM = 6613673


def _daq_ask_text(first):
    """(subject, body) of the request for more information: the pop-up shows exactly this."""
    hello = f"Hi {first}," if first else "Hello,"
    return DAQ_ASK_SUBJECT, (
        f"{hello}\n\nThank you for requesting access to our deal terms. For compliance, we need to "
        "know a bit more about you before we can open them up. Could you reply with any one of these:\n\n"
        "- A link to your LinkedIn profile\n"
        "- A few lines about your investment background and how you qualify as an accredited investor\n"
        f"- Or complete the Investor Qualification Form: {IQF_URL_NATURAL}\n\n"
        f"If you invest through a company or fund, please use this version of the form instead: {IQF_URL_ENTITY}\n\n"
        "Thanks,\nChad Gracia\n")


# Bell on rows already asked: a follow-up, at most one per DAQ_REMIND_GAP (stops double clicks).
DAQ_REMIND_GAP = 20 * 3600


def _daq_remind_text(first):
    """(subject, body) of the follow-up to someone already asked: the pop-up shows exactly this."""
    hello = f"Hi {first}," if first else "Hello,"
    return DAQ_ASK_SUBJECT, (
        f"{hello}\n\nFollowing up on your request for access to our deal terms. I still need one of these "
        "before I can open them up:\n\n"
        "- A link to your LinkedIn profile (just reply with it)\n"
        f"- Or the Investor Qualification Form: {IQF_URL_NATURAL}\n\n"
        f"If you invest through a company or fund, please use this version of the form instead: {IQF_URL_ENTITY}\n\n"
        "If you're no longer interested, just let me know and I'll close your request.\n\n"
        "Thanks,\nChad Gracia\n")


def _daq_ask_count(it):
    """How many times this item has been emailed for more information."""
    try:
        return max(int(it.get("asked_count") or 0), 1 if it.get("asked_at") else 0)
    except (AttributeError, TypeError, ValueError):
        return 0


def _daq_asked_state(it):
    """True while an 'asked for more info' item is parked: asked_at is set and the person
    has not asked again or sent details since (last_at / details_at not newer)."""
    if not isinstance(it, dict) or not it.get("asked_at"):
        return False
    at = _daq_ts(it.get("asked_at"))
    if at is None:
        return False
    for k in ("last_at", "details_at", "replied_at"):
        t = _daq_ts(it.get(k))
        if t is not None and t > at:
            return False
    return True


# ── Automatic requests for LinkedIn / IQF ─────────────────────────────────────
# Runs once a day after the scheduled brief email. First request 1 day after the person asks
# for access, then reminders 3, 7 and 21 days after that first request, then nothing. The log
# is the source of truth for counts and stops: trades rewrites queue items when someone asks
# again, and dropped items can be re-queued, but neither may restart a series.
DAQ_AUTO_ASK = True                          # False = no automatic emails (bells still work)
DAQ_ASK_LOG_KEY = "deal-gate/ask-log.json"   # {email: {count, series_at, last_at, stop, stop_at}}
DAQ_AUTO_FIRST_AFTER = 86400
DAQ_AUTO_REMIND_DAYS = (3, 7, 21)            # days after the first request
DAQ_AUTO_MIN_GAP = 3 * 86400
DAQ_AUTO_SLACK = 2 * 3600                    # the daily run drifts by minutes
DAQ_AUTO_MAX_AGE = 30 * 86400                # never start a series on an old request
DAQ_AUTO_MAX_PER_RUN = 15
DAQ_EMAIL_STATUS_BAD = frozenset({3940558, 4943722, 4781320})   # Bouncing, Blocked, Unsubscribed
DAQ_CLOSED_MSG = "Your request is closed. We won&rsquo;t email you about it again."


def _daq_log_entry(log, email, item):
    """The person's log entry; requests sent before the log existed count from the item."""
    e = dict(log.get(email)) if isinstance(log.get(email), dict) else {}
    n = _daq_ask_count(item)
    if n > int(e.get("count") or 0):
        e.update(count=n, last_at=item.get("asked_at"))
    return e


def _daq_auto_next(email, item, log):
    """(epoch the next automatic email is due, '') or (None, why there is none)."""
    e = _daq_log_entry(log, email, item)
    if e.get("stop"):
        return None, str(e["stop"])
    if item.get("snoozed_until"):
        return None, "snoozed"
    if item.get("replied_at"):
        return None, "replied"
    if _daq_linkedin(item.get("linkedin")):
        return None, "LinkedIn given"
    n, last = int(e.get("count") or 0), _daq_ts(e.get("last_at"))
    if n == 0:
        first = _daq_ts(item.get("first_at") or item.get("last_at"))
        return (None, "no date") if first is None else (first + DAQ_AUTO_FIRST_AFTER, "")
    if last is None:
        return None, "no date"
    details = _daq_ts(item.get("details_at"))
    if details is not None and details > last:
        return None, "sent details"
    series = _daq_ts(e.get("series_at"))
    if series is None:                       # first asked before automation: one reminder only
        return (None, "finished") if n >= 2 else (last + DAQ_AUTO_REMIND_DAYS[0] * 86400, "")
    if n > len(DAQ_AUTO_REMIND_DAYS):
        return None, "finished"
    return max(series + DAQ_AUTO_REMIND_DAYS[n - 1] * 86400, last + DAQ_AUTO_MIN_GAP), ""


def _daq_log_stop(s3, email, why, iso):
    """End this person's automatic emails for good. True when saved; never raises."""
    try:
        log = _daq_read(s3, DAQ_ASK_LOG_KEY)
        e = dict(log.get(email)) if isinstance(log.get(email), dict) else {}
        e.update(stop=why, stop_at=iso)
        log[email] = e
        _daq_write(s3, DAQ_ASK_LOG_KEY, log)
        return True
    except Exception as ex:
        print(f"access-queue: ask log stop failed ({type(ex).__name__})")
        return False


def _daq_log_sent(s3, email, item, iso):
    """Count one request (called BEFORE sending, so a failed save can never repeat an email)."""
    log = _daq_read(s3, DAQ_ASK_LOG_KEY)
    e = _daq_log_entry(log, email, item)
    if not e.get("count"):
        e["series_at"] = iso
    e.update(count=int(e.get("count") or 0) + 1, last_at=iso)
    log[email] = e
    _daq_write(s3, DAQ_ASK_LOG_KEY, log)


def _daq_close_url(email):
    """Opaque 'close my request' link: carries no address. '' without the signing secret."""
    if not os.environ.get("MAILER_CLICK_SECRET"):
        return ""
    return MAILER_BASE_URL + "?view=access-close&t=" + _mailer_token(email, "access-close")


def _daq_with_close(text, url):
    """The request email with the close link in place of the manual opt-out line."""
    text = text.replace("If you're no longer interested, just let me know and I'll close your request.\n\n", "")
    return text.replace("Thanks,\nChad Gracia\n",
                        f"No longer interested? Close your request and I won't email you about it again: {url}\n\n"
                        "Thanks,\nChad Gracia\n")


def _daq_live_block(pid, jwt):
    """Live Pipeline check right before an automatic email: why not to send, or ''.
    The hourly snapshot can lag an IQF, an approval or a bounce."""
    cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
    if cur.get("status") != 200 or not isinstance(cur.get("data"), dict):
        return "Pipeline read failed"
    p = cur["data"]
    levels = {str(x) for x in _cf_option_ids(p, DAQ_IL_FIELD)}
    if levels & DAQ_IL_CLEARED or "6950562" in levels:
        return "Investor Level already decided"
    if _cf_option_ids(p, CF_IQF) & {OPT_IQF_YES, OPT_IQF_PENDING, OPT_IQF_UNNECESSARY}:
        return "IQF on file"
    if _cf_option_ids(p, CF_EMAIL_STATUS) & DAQ_EMAIL_STATUS_BAD:
        return "email status"
    if {str(x) for x in _cf_option_ids(p, DAQ_TRANSACTOR_FIELD)} & DAQ_BROKER_TRANSACTOR_IDS:
        return "intermediary"
    return ""


def _daq_auto_ask_run(s3=None, ses=None, jwt=None, now=None, time_left=None):
    """Send today's automatic requests. Never raises; anything unreadable = send nothing."""
    if not DAQ_AUTO_ASK:
        return 0
    now = time.time() if now is None else now
    iso = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")
    sent = 0
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        if not os.environ.get("MAILER_CLICK_SECRET"):
            print("auto-ask: no signing secret, nothing sent")
            return 0
        items = _daq_read(s3, DAQ_QUEUE_KEY).get("items") or {}
        log = _daq_read(s3, DAQ_ASK_LOG_KEY)
        unsub = _load_unsubscribed(s3)["emails"]
        people = _daq_people(s3)
        if not people:
            print("auto-ask: people index unreadable, nothing sent")
            return 0
        due = []
        for email, it in items.items():
            if not isinstance(it, dict) or it.get("accredited") == "intermediary" or email in unsub:
                continue
            if email.rsplit("@", 1)[-1] in ROLE_STAFF_DOMAINS | MAILER_BLOCK_DOMAINS:
                continue
            at, _why = _daq_auto_next(email, it, log)
            if at is None or now < at - DAQ_AUTO_SLACK:
                continue
            asked = max((_daq_ts(it.get(k)) or 0) for k in ("first_at", "last_at"))
            if not _daq_log_entry(log, email, it).get("count") and now - asked > DAQ_AUTO_MAX_AGE:
                continue
            pid = _daq_resolve(email, it, people)[0]
            if _daq_person_cleared(pid, people) or _daq_is_broker(pid, people):
                continue
            due.append((at, email, it, pid))
        due.sort(key=lambda d: d[0])
        if due:
            jwt = jwt or get_jwt()
        for _at, email, it, pid in due[:DAQ_AUTO_MAX_PER_RUN]:
            if time_left is not None and time_left() < 20000:
                print("auto-ask: out of time, the rest go tomorrow")
                break
            pid = pid or _daq_live_person_id(email, jwt)
            why = _daq_live_block(pid, jwt) if pid else ""
            if why:
                print(f"auto-ask: one skipped ({why})")
                continue
            r = _daq_ask(s3, ses, jwt, email, pid, it, people, iso, auto=True)
            if DAQ_ASK_FAILED_MSG not in str(r.get("body") or ""):
                sent += 1
    except Exception as e:
        print(f"auto-ask: stopped ({type(e).__name__})")
    print(f"auto-ask: {sent} sent")
    return sent


def _handle_access_close(params, method, s3=None, now=None):
    """?view=access-close&t=<token>: GET only shows the button (mail scanners open links);
    POST ends the automatic emails and takes the request off the queue. No Pipeline write."""
    token = str(params.get("t") or "")
    if not re.match(r"^[0-9a-f]{24}$", token) or not os.environ.get("MAILER_CLICK_SECRET"):
        return {"statusCode": 403, "body": "Invalid link"}
    if method != "POST":
        page = _weekly_unsub_page()
        for a, b in (("<title>Weekly updates</title>", "<title>Your request</title>"),
                     ("Unsubscribe from the weekly updates?", "Close your access request?"),
                     ("Confirm below and we&rsquo;ll stop sending the weekly Pre-IPO Highlights email.",
                      "Confirm below and we won&rsquo;t email you about it again."),
                     (">Unsubscribe</button>", ">Close my request</button>")):
            page["body"] = page["body"].replace(a, b)
        return page
    failed = {"statusCode": 500, "body": "Error"}        # the page's script shows its own error text
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        email = next((e for e in _daq_read(s3, DAQ_ASK_LOG_KEY)
                      if hmac.compare_digest(_mailer_token(e, "access-close"), token)), None)
    except Exception as e:
        print(f"access-close: log unreadable ({type(e).__name__})")
        return failed
    if not email:
        return failed
    iso = datetime.fromtimestamp(time.time() if now is None else now, timezone.utc).isoformat(timespec="seconds")
    if not _daq_log_stop(s3, email, "closed by them", iso):
        return failed
    _daq_drop_items(s3, [email], "closed by the person")
    return _json_msg(True, DAQ_CLOSED_MSG)


# Same list as trades' FREE_EMAIL_DOMAINS.
DAQ_FREE_MAIL = frozenset({
    "gmail.com", "googlemail.com", "outlook.com", "hotmail.com", "live.com", "msn.com", "yahoo.com",
    "yahoo.co.uk", "ymail.com", "aol.com", "icloud.com", "me.com", "mac.com", "proton.me", "protonmail.com",
    "pm.me", "gmx.com", "gmx.de", "mail.com", "mail.ru", "yandex.ru", "yandex.com", "zoho.com", "fastmail.com",
    "hushmail.com", "qq.com", "163.com", "126.com", "naver.com", "web.de", "t-online.de", "orange.fr", "free.fr",
    "comcast.net", "verizon.net", "sbcglobal.net", "btinternet.com", "bigpond.com", "rogers.com", "shaw.ca",
    # beyond the minimum list
    "outlook.co.uk", "hotmail.co.uk", "hotmail.fr", "live.co.uk", "yahoo.ca", "yahoo.fr", "yahoo.de",
    "yahoo.co.jp", "yahoo.com.au", "rocketmail.com", "gmx.net", "gmx.at", "gmx.ch", "mail.ch", "tutanota.com",
    "tuta.io", "hey.com", "att.net", "cox.net", "charter.net", "earthlink.net", "optonline.net", "bellsouth.net",
    "frontier.com", "libero.it", "virgilio.it", "laposte.net", "sfr.fr", "wanadoo.fr", "freenet.de", "seznam.cz",
    "wp.pl", "o2.pl", "interia.pl", "ukr.net", "i.ua", "rambler.ru", "bk.ru", "list.ru", "inbox.ru", "sina.com",
    "sohu.com", "yeah.net", "foxmail.com", "hanmail.net", "daum.net", "rediffmail.com", "ntlworld.com",
    "sky.com", "talktalk.net", "virginmedia.com", "blueyonder.co.uk", "telus.net", "sympatico.ca",
    "optusnet.com.au", "xtra.co.nz", "zoho.eu", "mailbox.org", "posteo.de", "duck.com", "aim.com"})


def _daq_parked(email, it):
    """Row belongs under 'Awaiting access'. A firm address that only got the automatic email
    stays in the main list, so a fund never drops out of sight before Chad has looked."""
    if not _daq_asked_state(it):
        return False
    return not (it.get("auto_asked") and email.rsplit("@", 1)[-1] not in DAQ_FREE_MAIL)


DAQ_RUN_UTC = 3 * 3600 + 60                  # the scheduled brief starts at 03:01 UTC


def _daq_next_label(email, it, log, now):
    """'Next reminder 2027-01-03' / why there is none, for the queue rows."""
    if log is None:
        return "Automatic emails paused: log unreadable"
    if not DAQ_AUTO_ASK:
        return ""
    at, why = _daq_auto_next(email, it, log)
    if at is None:
        return "No more automatic emails" if why else ""
    t = max(at - DAQ_AUTO_SLACK, now)
    run = t - t % 86400 + DAQ_RUN_UTC
    if run <= t:
        run += 86400
    return "Next automatic email " + datetime.fromtimestamp(run, timezone.utc).strftime("%Y-%m-%d")


def _daq_newsletter_confirm(pid, jwt):
    """Weekly Newsletter -> Confirm when the field is blank. Never touches an existing value
    (Subscribed, Hold, Unsubscribed...). Returns a short result label; never raises."""
    if not pid:
        return "no CRM record"
    try:
        jwt = jwt or get_jwt()
        cur = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt)
        if cur.get("status") != 200 or not isinstance(cur.get("data"), dict):
            return f"read failed ({cur.get('status')})"
        if _cf_option_ids(cur["data"], DAQ_NEWSLETTER_FIELD):
            return "left as is"
        res = call_pipeline_api("PUT", f"/people/{pid}.json",
                                {"person": {"custom_fields": {DAQ_NEWSLETTER_FIELD: DAQ_NEWSLETTER_CONFIRM}}},
                                jwt=jwt)
        return "set to Confirm" if res.get("status") == 200 else f"write failed ({res.get('status')})"
    except Exception as e:
        return f"failed ({type(e).__name__})"


def _html_paragraphs_to_text(h):
    """Plain text of each <p> in `h` (tags stripped, entities unescaped), one blank line between."""
    paras = (" ".join(unescape(re.sub(r"<[^>]+>", "", b)).split())
             for b in re.findall(r"<p\b[^>]*>(.*?)</p>", h, re.S))
    return "\n\n".join(x for x in paras if x)


# Generated from the HTML constant so the wording can never drift from it.
MAILER_DISCLOSURE_TEXT = _html_paragraphs_to_text(MAILER_DISCLOSURE_HTML)

DAQ_SIGNATURE_TEXT = (
    "Chad Gracia\n"
    "Registered Representative, Rainmaker Securities\n"
    "WhatsApp: +1-917-549-8969\n\n"
    "Indications for Accredited Investors: https://trades.graciagroup.com/\n\n"
    + MAILER_DISCLOSURE_TEXT + "\n")

DAQ_EMAIL_FONT_STYLE = "font-family:Aptos, Calibri, Arial, sans-serif;font-size:11pt;color:#000000;width:100%;"
_DAQ_URL_RE = re.compile(r"https://[^\s<>\"']+")


def _daq_strip_signoff(text):
    """Body text without a trailing "Chad Gracia" sign-off line (the signature supplies the name)."""
    t = (text or "").rstrip()
    if t == "Chad Gracia" or t.endswith("\nChad Gracia"):
        t = t[:-len("Chad Gracia")].rstrip()
    return t


def _daq_line_html(line):
    """One escaped line with every https:// URL as a clickable link."""
    out, pos = [], 0
    for m in _DAQ_URL_RE.finditer(line):
        url = m.group(0).rstrip(".,;:!?)")
        out.append(escape(line[pos:m.start()]))
        out.append(f'<a href="{escape(url, quote=True)}" style="color:#1d4ed8;">{escape(url)}</a>')
        pos = m.start() + len(url)
    out.append(escape(line[pos:]))
    return "".join(out)


def _daq_email_parts(text):
    """(html, text) bodies: the body (sign-off dropped) + the mailer signature and RMS disclosure."""
    body = _daq_strip_signoff(text)
    paras = ['<p style="margin:0 0 12px 0;">' + "<br>".join(_daq_line_html(ln) for ln in b.strip("\n").split("\n"))
             + "</p>" for b in re.split(r"\n[ \t]*\n", body) if b.strip()]
    html_body = (f'<html><body style="margin:0;padding:0;"><div style="{DAQ_EMAIL_FONT_STYLE}">'
                 + "".join(paras) + MAILER_SIGNATURE_HTML + "</div></body></html>")
    return html_body, f"{body}\n\n{DAQ_SIGNATURE_TEXT}"


def _daq_ses_send(ses, email, subject, text, close_url=""):
    """One SES email to `email`, same From / Reply-To / BCC as the approval email, with an
    Html part and a Text part, both carrying the signature and RMS disclosure. Raises on failure."""
    html_body, text_body = _daq_email_parts(text)
    if close_url:
        html_body = html_body.replace(f">{escape(close_url)}</a>", ">Close my request</a>")
    (ses or boto3.client("ses", region_name=SES_REGION)).send_email(
        Source=MAILER_FROM,
        Destination={"ToAddresses": [email], "BccAddresses": list(TO_ADDRS)},
        ReplyToAddresses=["cgracia@rainmakersecurities.com"],
        Message={"Subject": {"Data": subject, "Charset": "UTF-8"},
                 "Body": {"Html": {"Data": html_body, "Charset": "UTF-8"},
                          "Text": {"Data": text_body, "Charset": "UTF-8"}}})


def _daq_invited_at(queue, email, now):
    """ISO time this address was invited within the last DAQ_INVITE_DAYS days, else ''."""
    inter = queue.get("intermediaries") if isinstance(queue.get("intermediaries"), dict) else {}
    rec = inter.get(email) if isinstance(inter.get(email), dict) else {}
    at = str(rec.get("invited_at") or "")
    try:
        if at and now - datetime.fromisoformat(at).timestamp() < DAQ_INVITE_DAYS * 86400:
            return at
    except (TypeError, ValueError):
        pass
    return ""


def _daq_send_approval_email(ses, email, first, path):
    """ONE email to the approved address. Same sender (MAILER_FROM) and reply-to as
    the client mailer, BCC to the brief recipient (TO_ADDRS), matching trades'
    one-click-link email. Returns True when SES accepted it; never raises."""
    hello = f"Hi {first}," if first else "Hello,"
    text = (f"{hello}\n\nYour access to deal terms at Gracia Group is approved.\n\n"
            f"View the deal: {_daq_return_link(path)}\n\n"
            "If I can help with anything, just reply to this email.\n\nChad Gracia\n")
    try:
        _daq_ses_send(ses, email, DAQ_APPROVED_SUBJECT, text)
        print("access-queue: approval email sent")
        return True
    except Exception as e:
        print(f"access-queue: approval email failed ({type(e).__name__})")
        return False


def _daq_real_name(name):
    """The Pipeline name unless every part of it is blank or a placeholder."""
    parts = [p for p in str(name or "").split() if p.strip().lower() not in DAQ_PLACEHOLDER_NAMES]
    n = str(name or "").strip()
    return n if parts and n.lower() not in DAQ_PLACEHOLDER_NAMES else ""


def _daq_option_ids(value):
    out = set()
    for item in (value if isinstance(value, list) else [value]):
        if isinstance(item, dict):
            item = item.get("option_id") or item.get("id") or item.get("value")
        if item not in (None, ""):
            out.add(str(item).split(".")[0])
    return out


def _daq_emails(p):
    """Lowercased, trimmed emails: all three Pipeline slots (email, email2,
    home_email) plus any other email* field (same rule as the deal gate)."""
    out = set()
    for k, v in p.items():
        if not isinstance(k, str) or not (k.lower().startswith("email") or k.lower() == "home_email"):
            continue
        for item in (v if isinstance(v, list) else [v]):
            if isinstance(item, dict):
                item = item.get("email") or item.get("address") or item.get("value")
            if isinstance(item, str) and "@" in item:
                out.add(item.strip().lower())
    return out


def _daq_people(s3=None):
    """(by_email {email: [pid]}, by_id {pid: (name, company, level ids)}) from
    people-slim.json (never people.json), cached by ETag. None on failure."""
    now = time.time()
    c = _daq_slim_cache
    if c["by_id"] is not None and now - c["checked_at"] < DAQ_SLIM_TTL:
        return c["by_email"], c["by_id"]
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        etag = s3.head_object(Bucket=S3_BUCKET, Key=DAQ_SLIM_KEY).get("ETag")
        if c["by_id"] is not None and etag and etag == c["etag"]:
            c["checked_at"] = now
            return c["by_email"], c["by_id"]
        data = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=DAQ_SLIM_KEY)["Body"].read())
        by_email, by_id = {}, {}
        for p in (data.get("people") or []) if isinstance(data, dict) else []:
            if not isinstance(p, dict) or p.get("id") is None:
                continue
            pid = str(p["id"])
            cf = p.get("custom_fields") if isinstance(p.get("custom_fields"), dict) else {}
            name = p.get("full_name") or p.get("name") or " ".join(
                x for x in ((p.get("first_name") or "").strip(), (p.get("last_name") or "").strip()) if x)
            co = p.get("company") if isinstance(p.get("company"), dict) else {}
            company = co.get("name") or p.get("company_name") or ""
            by_id[pid] = (str(name or "").strip(), str(company or "").strip(),
                          frozenset(_daq_option_ids(cf.get(DAQ_IL_FIELD))),
                          frozenset(_daq_option_ids(cf.get(DAQ_TRANSACTOR_FIELD))),
                          frozenset(_daq_option_ids(cf.get(DAQ_PD_FIELD))),
                          str(p.get("first_name") or "").strip())
            for em in _daq_emails(p):
                by_email.setdefault(em, []).append(pid)
        c.update({"etag": etag, "checked_at": now, "by_email": by_email, "by_id": by_id})
        return by_email, by_id
    except Exception as e:
        print(f"access-queue: people-slim unreadable ({type(e).__name__})")
        return None


def _daq_read(s3, key):
    try:
        data = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read())
        return data if isinstance(data, dict) else {}
    except Exception as e:
        if "NoSuchKey" in type(e).__name__ or "NoSuchKey" in str(e):
            return {}
        raise


def _daq_write(s3, key, data):
    s3.put_object(Bucket=S3_BUCKET, Key=key, ContentType="application/json",
                  Body=json.dumps(data).encode("utf-8"))


def _daq_level_label(ids):
    ids = sorted(ids or ())
    return " / ".join(DAQ_IL_LABELS.get(i, f"Other ({i})") for i in ids) if ids else "Blank"


def _daq_resolve(email, item, people):
    """(pid or None, name, company, level label) for a queue item, by email. A
    person_id saved on the item (live match) counts even before the snapshot has it."""
    saved = str((item or {}).get("person_id") or "")
    if not people:
        if saved.isdigit():
            return saved, "", "", "unknown (people index unreadable)"
        return None, "", "", "unknown (people index unreadable)"
    by_email, by_id = people
    pids = sorted(by_email.get(email) or [])
    if not pids:
        if saved.isdigit():
            return saved, "", "", "not in snapshot yet"
        return None, "", "", "not in CRM yet"
    want = str((item or {}).get("person_id") or "")
    pid = want if want in pids else pids[0]
    name, company, levels = (by_id.get(pid) or ("", "", frozenset()))[:3]
    return pid, name, company, _daq_level_label(levels)


DAQ_LIVE_EVERY = 600          # at most one live lookup per item per 10 minutes
DAQ_LIVE_TIMEOUT = 3
DAQ_LIVE_MAX_PER_RENDER = 3
_daq_live_tried = {}


def _daq_live_person_id(email, jwt, timeout=DAQ_LIVE_TIMEOUT):
    """One live Pipeline lookup by exact email (query by email, then compare the
    returned address case-insensitively). Person id str or None. Read-only."""
    want = (email or "").strip().lower()
    try:
        r = call_pipeline_api("GET", f"/people.json?conditions[email]={quote(want, safe='')}&per_page=3",
                              jwt=jwt, timeout=timeout)
        if r.get("status") == 200 and isinstance(r.get("data"), dict):
            for p in r["data"].get("entries") or []:
                if isinstance(p, dict) and p.get("id") is not None and want in {
                        str(p.get(k) or "").strip().lower() for k in ("email", "email2", "home_email")}:
                    return str(p["id"])
    except Exception as e:
        print(f"access-queue: live lookup failed ({type(e).__name__})")
    return None


def _daq_is_placeholder(v):
    return " ".join(str(v or "").split()).lower() in DAQ_PLACEHOLDER_NAMES


def _daq_sync_names(pid, item, jwt):
    """Once per item: write the form's first / last name to Pipeline ONLY where the
    current one is blank or a placeholder. Never touches any other field or creates
    anyone. True when done (written or nothing to write), False to retry later."""
    first = str(item.get("first_name") or "").strip()
    last = str(item.get("last_name") or "").strip()
    r = call_pipeline_api("GET", f"/people/{pid}.json", jwt=jwt, timeout=DAQ_LIVE_TIMEOUT)
    if r.get("status") != 200 or not isinstance(r.get("data"), dict):
        print(f"access-queue: name check failed ({r.get('status')})")
        return False
    cur = r["data"].get("person", r["data"])
    person = {}
    if first and _daq_is_placeholder(cur.get("first_name")):
        person["first_name"] = first
    if last and _daq_is_placeholder(cur.get("last_name")):
        person["last_name"] = last
    if not person:
        return True
    w = call_pipeline_api("PUT", f"/people/{pid}.json", {"person": person}, jwt=jwt, timeout=DAQ_LIVE_TIMEOUT)
    if w.get("status") != 200:
        print(f"access-queue: name write failed ({w.get('status')})")
        return False
    print(f"access-queue: placeholder name filled ({', '.join(sorted(person))})")
    return True


def _daq_catch_up(s3, items, people, now=None, jwt=None):
    """Items with form details but no person_id: find the person (snapshot, else one
    live lookup per item per 10 min), save person_id and, once, fill a placeholder
    name. Fail-soft; returns the (possibly updated) items."""
    now = time.time() if now is None else now
    found, lookups = {}, 0
    for email, it in items.items():
        if not isinstance(it, dict) or not it.get("details_at") or it.get("person_id"):
            continue
        pids = sorted((people[0].get(email) or [])) if people else []
        pid = pids[0] if pids else None
        if not pid:
            if now - _daq_live_tried.get(email, 0) < DAQ_LIVE_EVERY or lookups >= DAQ_LIVE_MAX_PER_RENDER:
                continue
            _daq_live_tried[email] = now
            lookups += 1
            try:
                jwt = jwt or get_jwt()
            except Exception as e:
                print(f"access-queue: no Pipeline token ({type(e).__name__})")
                return items
            pid = _daq_live_person_id(email, jwt)
        if pid:
            found[email] = pid
    if not found:
        return items
    iso = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")
    updates = {}
    for email, pid in found.items():
        upd = {"person_id": pid}
        if not items[email].get("names_synced_at"):
            try:
                jwt = jwt or get_jwt()
                if _daq_sync_names(pid, items[email], jwt):
                    upd["names_synced_at"] = iso
            except Exception as e:
                print(f"access-queue: name sync failed ({type(e).__name__})")
        updates[email] = upd
    try:
        q = _daq_read(s3, DAQ_QUEUE_KEY)
        qi = q.get("items") if isinstance(q.get("items"), dict) else {}
        for email, upd in updates.items():
            if isinstance(qi.get(email), dict):
                qi[email].update(upd)
        _daq_write(s3, DAQ_QUEUE_KEY, dict(q, items=qi,
                                           declined=q.get("declined") if isinstance(q.get("declined"), dict) else {}))
        print(f"access-queue: linked {len(updates)} item(s) to Pipeline")
    except Exception as e:
        print(f"access-queue: catch-up save failed ({type(e).__name__})")
    for email, upd in updates.items():
        items[email].update(upd)
    return items


def _render_access_queue_section(s3=None, now=None, jwt=None):
    """'Deal access queue (N)' for the online brief, then 'Auto-approved (last 7 days)';
    '' when both are empty or the queue is unreadable."""
    now = time.time() if now is None else now
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        auto = _daq_recent_auto(_daq_read(s3, DAQ_QUEUE_KEY), now)
    except Exception:
        auto = {}
    pending = _render_access_queue_pending(s3, now, jwt)
    if not auto:
        return pending
    return (pending or ('<div id="access-queue" data-owner="chad" style="border:1px solid #e5e7eb;'
                        'border-radius:8px;padding:16px 18px;margin:0 0 16px 0;background:#ffffff">'
                        f'<h2 style="{H2_STYLE}">Deal access queue (0)</h2></div>')) + _render_auto_approved(auto)


def _render_auto_approved(auto):
    """Read-only list of domain auto-approvals; the only action is Remove (off the list)."""
    key = os.environ.get("BRIEF_PAGE_KEY", "")
    action = escape("?view=access-queue&key=" + quote(key, safe=""), quote=True)
    small = "font-size:12px;color:#6b7280;"
    cell = TD_STYLE + " overflow-wrap:anywhere;"
    rows = []
    for email in sorted(auto, key=lambda e: str(auto[e].get("auto_approved_at") or ""), reverse=True):
        it = auto[email]
        pid, vid = str(it.get("person_id") or ""), str(it.get("voucher_id") or "")
        name = " ".join(x for x in (str(it.get("first_name") or "").strip(),
                                    str(it.get("last_name") or "").strip()) if x) or "(no name)"
        who = (f'<a href="https://app.pipelinecrm.com/people/{escape(pid)}" target="_blank" rel="noopener" '
               f'style="{LINK_STYLE_500}">{escape(name)}</a>') if pid.isdigit() else escape(name)
        person = (f'<div>{who}</div><div style="{small}">{escape(str(it.get("employer") or ""))}</div>'
                  f'<div style="{small}">{escape(email)}</div>')
        vname = escape(str(it.get("voucher_name") or "(no name)"))
        voucher = ((f'<a href="https://app.pipelinecrm.com/people/{escape(vid)}" target="_blank" rel="noopener" '
                    f'style="{LINK_STYLE_500}">{vname}</a>') if vid.isdigit() else vname)
        vouch = (f'<div>{voucher}</div><div style="{small}">{escape(str(it.get("voucher_level") or ""))}</div>'
                 f'<div style="{small}">Domain {escape(str(it.get("domain") or ""))}</div>')
        when = escape(str(it.get("auto_approved_at") or "")[:10])
        btn = (f'<form method="post" action="{action}" target="_self" style="display:inline-block;margin:0">'
               '<input type="hidden" name="act" value="remove">'
               f'<input type="hidden" name="email" value="{escape(email, quote=True)}">'
               '<button type="submit" style="padding:4px 10px;font-size:13px;border:1px solid #6b7280;'
               'background:#fff;color:#6b7280;border-radius:4px;cursor:pointer">Remove</button></form>')
        rows.append(f'<tr><td style="{cell}">{person}</td><td style="{cell}">{vouch}</td>'
                    f'<td style="{cell} white-space:nowrap;">{when}</td>'
                    f'<td style="{TD_STYLE} white-space:nowrap;">{btn}</td></tr>')
    head = "".join(f'<th style="text-align:left;padding:6px 8px;font-size:12px;color:#6b7280">{h}</th>'
                   for h in ("Person", "Vouched by", "Approved", ""))
    cols = "".join(f'<col style="width:{w}">' for w in ("38%", "34%", "14%", "14%"))
    return (f'<div id="access-auto-approved" data-owner="chad" style="border:1px solid #e5e7eb;border-radius:8px;'
            f'padding:16px 18px;margin:0 0 16px 0;background:#ffffff">'
            f'<h2 style="{H2_STYLE}">Auto-approved (last 7 days) ({len(rows)})</h2>'
            '<p style="margin:0 0 8px;font-size:13px;color:#6b7280">Cleared automatically because another '
            'cleared client shares their email domain. To reverse one, change the Investor Level in Pipeline. '
            'Remove only takes the row off this list.</p>'
            f'<table style="{TABLE_STYLE}"><colgroup>{cols}</colgroup><tr>{head}</tr>{"".join(rows)}</table></div>')


DAQ_SNOOZE_DAYS = 30
DAQ_JUNK_DAYS = 14


def _daq_ts(value):
    """Epoch seconds for an ISO time (naive = UTC), else None."""
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except Exception:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _daq_snooze_state(it, now):
    """'snoozed' (hidden), 'back' (was snoozed, now awake: expired or asked again) or ''."""
    if not isinstance(it, dict) or not it.get("snoozed_until"):
        return ""
    until, at = _daq_ts(it.get("snoozed_until")), _daq_ts(it.get("snoozed_at"))
    last = _daq_ts(it.get("last_at"))
    asked_again = last is not None and at is not None and last > at
    if until is not None and until > now and not asked_again:
        return "snoozed"
    return "back"


def _daq_junk(email, it, people, now):
    """No Pipeline person, no real name, first request more than DAQ_JUNK_DAYS old."""
    it = it if isinstance(it, dict) else {}
    pid, name, _co, _lvl = _daq_resolve(email, it, people)
    if pid:
        return False
    form_name = " ".join(x for x in (str(it.get("first_name") or "").strip(),
                                     str(it.get("last_name") or "").strip()) if x)
    if _daq_real_name(name) or _daq_real_name(form_name):
        return False
    first = _daq_ts(it.get("first_at") or it.get("last_at"))
    return first is not None and now - first > DAQ_JUNK_DAYS * 86400


def _render_access_queue_pending(s3, now, jwt):
    """'Deal access queue (N)' (pending items only); '' when empty or unreadable."""
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        items = _daq_read(s3, DAQ_QUEUE_KEY).get("items") or {}
        # Broker / adviser / finder answers are never part of the investor queue.
        if isinstance(items, dict):
            items = {e: it for e, it in items.items()
                     if not (isinstance(it, dict) and it.get("accredited") == "intermediary")}
    except Exception as e:
        print(f"access-queue: queue unreadable ({type(e).__name__})")
        return ""
    if not isinstance(items, dict) or not items:
        return ""
    people = _daq_people(s3)
    items = _daq_catch_up(s3, items, people, now, jwt)
    # Stale items for people who already clear the gate: removed silently, never shown
    # (a Decline would set a real client to Hold).
    cleared = [e for e, it in items.items()
               if _daq_person_cleared(_daq_resolve(e, it if isinstance(it, dict) else {}, people)[0], people)]
    if cleared:
        _daq_drop_items(s3, cleared)
        items = {e: it for e, it in items.items() if e not in cleared}
        if not items:
            return ""
    # Auto-cleanup: not in the CRM, no real name, older than 14 days. Skipped when the
    # people index is unreadable (every item would look "not in the CRM").
    junk = [e for e, it in items.items() if people and _daq_junk(e, it, people, now)]
    if junk:
        _daq_drop_items(s3, junk, "auto-cleaned (no CRM record, no name, over 14 days)")
        items = {e: it for e, it in items.items() if e not in junk}
        if not items:
            return ""
    key = os.environ.get("BRIEF_PAGE_KEY", "")
    action = escape("?view=access-queue&key=" + quote(key, safe=""), quote=True)
    small = "font-size:12px;color:#6b7280;"
    cell = TD_STYLE + " overflow-wrap:anywhere;"

    def btn(email, act, label, color):
        return (f'<form method="post" action="{action}" target="_self" style="display:inline-block;margin:0 4px 0 0">'
                f'<input type="hidden" name="act" value="{act}">'
                f'<input type="hidden" name="email" value="{escape(email, quote=True)}">'
                f'<button type="submit" style="padding:4px 10px;font-size:13px;border:1px solid {color};'
                f'background:#fff;color:{color};border-radius:4px;cursor:pointer">{label}</button></form>')

    def line(html, style=small):
        return f'<div style="{style}">{html}</div>' if html else ""

    rows, snoozed_rows, asked_rows = [], [], []
    try:
        ask_log = _daq_read(s3, DAQ_ASK_LOG_KEY)
    except Exception as e:
        print(f"access-queue: ask log unreadable ({type(e).__name__})")
        ask_log = None
    for email in sorted(items, key=lambda e: str((items[e] or {}).get("last_at") or ""), reverse=True):
        it = items[email] if isinstance(items[email], dict) else {}
        pid, name, company, level = _daq_resolve(email, it, people)
        broker = _daq_is_broker(pid, people)
        snooze = _daq_snooze_state(it, now)
        if snooze == "snoozed":
            form_name = " ".join(x for x in (str(it.get("first_name") or "").strip(),
                                             str(it.get("last_name") or "").strip()) if x)
            sname = escape(_daq_real_name(name) or form_name or "(no name)")
            if pid:
                sname = (f'<a href="https://app.pipelinecrm.com/people/{escape(pid)}" target="_blank" '
                         f'rel="noopener" style="{LINK_STYLE_500}">{sname}</a>')
            wakes = escape(str(it.get("snoozed_until") or "")[:10])
            snoozed_rows.append(
                f'<tr><td style="{cell}">{sname}</td><td style="{cell}">{escape(email)}</td>'
                f'<td style="{cell} white-space:nowrap;">Wakes {wakes}</td>'
                f'<td style="{TD_STYLE}">{btn(email, "wake", "Wake now", "#6b7280")}'
                f'{btn(email, "decline", "Decline", "#b91c1c")}</td></tr>')
            continue
        if not broker and _daq_parked(email, it):
            form_name = " ".join(x for x in (str(it.get("first_name") or "").strip(),
                                             str(it.get("last_name") or "").strip()) if x)
            crm_name = _daq_real_name(name)
            aname = escape(crm_name or form_name or "(no name)")
            if pid:
                aname = (f'<a href="https://app.pipelinecrm.com/people/{escape(pid)}" target="_blank" '
                         f'rel="noopener" style="{LINK_STYLE_500}">{aname}</a>')
            if crm_name and form_name and form_name.lower() != crm_name.lower():
                aname += line("Signed up as " + escape(form_name))
            asked = escape(str(it.get("asked_at") or "")[:10])
            times = _daq_ask_count(it)
            rsubj, rbody = _daq_remind_text(_daq_invite_first(pid, it, people))
            remind = (f'<button type="button" class="daq-bell" data-act="ask" data-keep="1" '
                      f'data-title="Send a reminder" title="Remind: LinkedIn or IQF" '
                      f'aria-label="Send a reminder" data-email="{escape(email, quote=True)}" '
                      f'data-subject="{escape(rsubj, quote=True)}" data-body="{escape(rbody, quote=True)}" '
                      'style="padding:4px 8px;font-size:13px;border:1px solid #6b7280;background:#fff;'
                      'border-radius:4px;cursor:pointer;margin:0 4px 0 0">&#128276;</button>')
            asked_rows.append(
                f'<tr><td style="{cell}">{aname}</td><td style="{cell}">{escape(email)}</td>'
                f'<td class="daq-asked" style="{cell}">Emailed {asked}'
                + (f' ({times} times)' if times > 1 else '')
                + line(escape(_daq_next_label(email, it, ask_log, now))) + '</td>'
                f'<td style="{TD_STYLE}">' + remind
                + (btn(email, "approve", "Approve", "#15803d") if pid else "")
                + f'{btn(email, "decline", "Decline", "#b91c1c")}'
                + f'{btn(email, "replied", "They replied", "#6b7280")}</td></tr>')
            continue
        when = str(it.get("last_at") or it.get("first_at") or "")[:10]
        form_name = " ".join(x for x in (str(it.get("first_name") or "").strip(),
                                         str(it.get("last_name") or "").strip()) if x)
        name = _daq_real_name(name) or form_name
        # The "Access request" email uses the form name; show it when Pipeline has another one.
        alias = form_name if form_name and form_name.lower() != name.lower() else ""
        who = escape(name or "(no name)")
        if pid:
            who = (f'<a href="https://app.pipelinecrm.com/people/{escape(pid)}" target="_blank" '
                   f'rel="noopener" style="{LINK_STYLE_500}">{who}</a>')
        person = (line(who, "") + line("Signed up as " + escape(alias) if alias else "")
                  + line(escape(company)) + line(escape(email)))
        acc = DAQ_ACCREDITED.get(it.get("accredited"), "")
        status = (line("Intermediary: Partner Desk", "") if broker
                  else line(escape(level), "") + line(f"Accredited: {escape(acc)}" if acc else ""))
        li = _daq_linkedin(it.get("linkedin"))
        details = (line(escape(str(it.get("country") or "").strip()), "")
                   + line(escape(str(it.get("employer") or "").strip()), "")
                   + line(f'<a href="{escape(li, quote=True)}" target="_blank" rel="noopener noreferrer" '
                          f'style="{LINK_STYLE_500}">LinkedIn</a>' if li else "", ""))
        src = str(it.get("from") or "")
        from_html = (f'<a href="{escape(DAQ_SITE + src, quote=True)}" target="_blank" rel="noopener" '
                     f'style="{LINK_STYLE_500}">From {escape(src)}</a>') if src.startswith("/") else ""
        requested = (line(escape(when), "white-space:nowrap;")
                     + line("Back from snooze" if snooze == "back" else "") + line(from_html))
        if not broker:
            if _daq_ts(it.get("replied_at")) is not None:
                requested += line("They replied")
            elif _daq_asked_state(it):
                requested += line("Emailed " + escape(str(it.get("asked_at"))[:10]))
            requested += line(escape(_daq_next_label(email, it, ask_log, now)))
        if broker:
            subj, body = _daq_invite_text(_daq_invite_first(pid, it, people))
            bell = (f'<button type="button" class="daq-bell" title="Invite to the Partner Desk" '
                    f'aria-label="Invite to the Partner Desk" data-email="{escape(email, quote=True)}" '
                    f'data-subject="{escape(subj, quote=True)}" data-body="{escape(body, quote=True)}" '
                    'style="padding:4px 8px;font-size:13px;border:1px solid #6b7280;background:#fff;'
                    'border-radius:4px;cursor:pointer;margin:0 4px 0 0">&#128276;</button>')
            buttons = bell + btn(email, "remove", "Remove", "#6b7280")
        else:
            asubj, abody = (_daq_remind_text if _daq_asked_state(it) else _daq_ask_text)(
                _daq_invite_first(pid, it, people))
            ask_bell = (f'<button type="button" class="daq-bell" data-act="ask" '
                        f'data-title="Ask for more information" title="Ask for more information" '
                        f'aria-label="Ask for more information" data-email="{escape(email, quote=True)}" '
                        f'data-subject="{escape(asubj, quote=True)}" data-body="{escape(abody, quote=True)}" '
                        'style="padding:4px 8px;font-size:13px;border:1px solid #6b7280;background:#fff;'
                        'border-radius:4px;cursor:pointer;margin:0 4px 0 0">&#128276;</button>')
            buttons = (ask_bell + (btn(email, "approve", "Approve", "#15803d") if pid else "")
                       + btn(email, "decline", "Decline", "#b91c1c")
                       + btn(email, "snooze", "Snooze", "#6b7280"))
        rows.append(
            f'<tr><td style="{cell}">{person}</td><td style="{cell}">{status}</td>'
            f'<td style="{cell}">{details}</td><td style="{cell}">{requested}</td>'
            f'<td style="{TD_STYLE}">{buttons}</td></tr>')
    head = "".join(f'<th style="text-align:left;padding:6px 8px;font-size:12px;color:#6b7280">{h}</th>'
                   for h in ("Person", "Status", "Details", "Requested", ""))
    cols = "".join(f'<col style="width:{w}">' for w in ("25%", "15%", "13%", "16%", "31%"))
    sub_cols = "<colgroup>" + "".join(f'<col style="width:{w}">' for w in ("18%", "27%", "19%", "36%")) + "</colgroup>"
    snoozed_html = ""
    if snoozed_rows:
        snoozed_html = (f'<details style="margin:10px 0 0"><summary style="cursor:pointer;font-size:13px;'
                        f'color:#6b7280">Snoozed ({len(snoozed_rows)})</summary>'
                        f'<table style="{TABLE_STYLE}">{sub_cols}{"".join(snoozed_rows)}</table></details>')
    if asked_rows:
        snoozed_html += (f'<details style="margin:10px 0 0"><summary style="cursor:pointer;font-size:13px;'
                         f'color:#6b7280">Awaiting access: asked for LinkedIn or IQF ({len(asked_rows)})</summary>'
                         f'<table style="{TABLE_STYLE}">{sub_cols}{"".join(asked_rows)}</table></details>')
    return (f'<div id="access-queue" data-owner="chad" style="border:1px solid #e5e7eb;border-radius:8px;'
            f'padding:16px 18px;margin:0 0 16px 0;background:#ffffff">'
            f'<h2 style="{H2_STYLE}">Deal access queue ({len(rows)})</h2>'
            '<p style="margin:0 0 8px;font-size:13px;color:#6b7280">Approve unlocks deal terms and emails the '
            'person a link. Decline sets Hold; Snooze hides the request for 30 days; neither sends anything. '
            'The bell asks for their LinkedIn or the IQF. If you do nothing, that email goes out by itself '
            'after a day, with reminders 3, 7 and 21 days later. Approve, Decline, Snooze or '
            '"They replied" stops them.</p>'
            f'<table style="{TABLE_STYLE}"><colgroup>{cols}</colgroup><tr>{head}</tr>{"".join(rows)}</table>'
            + snoozed_html + (_daq_invite_modal(action) if 'class="daq-bell"' in "".join(rows + asked_rows) else "") + '</div>')


# In-page pop-up for the Partner Desk invitation (never alert/confirm/prompt).
# Send is a POST behind the page key; Cancel or a click outside closes it.
DAQ_INVITE_SCRIPT = """<script>(function(){
var m=document.getElementById('daq-invite-modal');if(!m)return;
var f=document.getElementById('daq-invite-form'),send=document.getElementById('daq-invite-send'),
cancel=document.getElementById('daq-invite-cancel'),st=document.getElementById('daq-invite-status'),row=null,busy=false,keep=false;
function close(){if(busy)return;m.style.display='none';}
function reset(){st.style.display='none';st.textContent='';send.style.display='';send.disabled=false;
send.textContent='Send';cancel.textContent='Cancel';}
document.querySelectorAll('.daq-bell').forEach(function(b){b.addEventListener('click',function(){
reset();row=b.closest('tr');keep=b.getAttribute('data-keep')==='1';
document.getElementById('daq-invite-to').textContent=b.getAttribute('data-email');
document.getElementById('daq-invite-subject').textContent=b.getAttribute('data-subject');
document.getElementById('daq-invite-body').textContent=b.getAttribute('data-body');
document.getElementById('daq-invite-email').value=b.getAttribute('data-email');
document.getElementById('daq-invite-act').value=b.getAttribute('data-act')||'invite';
document.getElementById('daq-invite-title').textContent=b.getAttribute('data-title')||'Invite to the Partner Desk';
m.style.display='flex';});});
function finish(msg){busy=false;var ok=msg===null||(/sent/i.test(msg)&&!/could not be sent|Nothing changed/i.test(msg));
if(ok&&row){if(keep){var c=row.querySelector('.daq-asked'),k=row.querySelector('.daq-bell');
if(c)c.textContent='Reminded just now';if(k){k.disabled=true;k.style.opacity='.4';}}else{row.style.display='none';}}
if(msg===null){m.style.display='none';return;}
st.textContent=msg;st.style.display='block';send.style.display='none';cancel.textContent='Close';}
f.addEventListener('submit',function(e){if(!window.fetch)return;e.preventDefault();if(busy)return;
busy=true;send.disabled=true;send.textContent='Sending...';
fetch(f.action,{method:'POST',body:new URLSearchParams(new FormData(f)),redirect:'manual',credentials:'same-origin'})
.then(function(r){if(r.type==='opaqueredirect'||(r.status>=300&&r.status<400)){finish(null);return;}
return r.text().then(function(t){var d=new DOMParser().parseFromString(t,'text/html');var p=d.querySelector('p');
finish(p?p.textContent:'Done.');});})
.catch(function(){busy=false;finish('Could not reach the server. Nothing was confirmed; reload the brief and check before trying again.');});});
cancel.addEventListener('click',close);
m.addEventListener('click',function(e){if(e.target===m)close();});
document.addEventListener('keydown',function(e){if(e.key==='Escape')close();});
})();</script>"""


def _daq_invite_modal(action):
    return (
        '<div id="daq-invite-modal" style="display:none;position:fixed;inset:0;background:rgba(0,0,0,.4);'
        'z-index:1000;align-items:center;justify-content:center;padding:16px">'
        '<div role="dialog" aria-modal="true" aria-labelledby="daq-invite-title" style="background:#fff;'
        'border-radius:8px;max-width:560px;width:100%;padding:18px 20px;font-family:Arial,sans-serif;'
        'box-shadow:0 10px 30px rgba(0,0,0,.25)">'
        '<h3 id="daq-invite-title" style="margin:0 0 10px;font-size:16px">Invite to the Partner Desk</h3>'
        '<div style="font-size:13px;margin:0 0 4px">To: <span id="daq-invite-to"></span></div>'
        '<div style="font-size:13px;margin:0 0 8px">Subject: <span id="daq-invite-subject"></span></div>'
        '<pre id="daq-invite-body" style="white-space:pre-wrap;font-family:Arial,sans-serif;font-size:13px;'
        'background:#f9fafb;border:1px solid #e5e7eb;border-radius:4px;padding:10px;margin:0 0 6px"></pre>'
        '<div style="font-size:12px;color:#6b7280;margin:0 0 12px">'
        'Your signature and the RMS disclosure are added automatically.</div>'
        '<div id="daq-invite-status" style="display:none;font-size:13px;margin:0 0 12px"></div>'
        f'<form method="post" action="{action}" target="_self" id="daq-invite-form" style="margin:0;text-align:right">'
        '<input type="hidden" name="act" id="daq-invite-act" value="invite">'
        '<input type="hidden" name="email" id="daq-invite-email" value="">'
        '<button type="button" id="daq-invite-cancel" style="padding:6px 14px;font-size:13px;'
        'border:1px solid #6b7280;background:#fff;color:#6b7280;border-radius:4px;cursor:pointer;'
        'margin:0 6px 0 0">Cancel</button>'
        '<button type="submit" id="daq-invite-send" style="padding:6px 14px;font-size:13px;border:1px solid #15803d;'
        'background:#15803d;color:#fff;border-radius:4px;cursor:pointer">Send</button></form></div></div>'
        + DAQ_INVITE_SCRIPT)


def _daq_form(event):
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        try:
            raw = base64.b64decode(raw).decode("utf-8", "replace")
        except Exception:
            raw = ""
    from urllib.parse import parse_qs
    return {k: v[0] for k, v in parse_qs(raw, keep_blank_values=True).items()}


def _daq_page(msg):
    key = os.environ.get("BRIEF_PAGE_KEY", "")
    back = escape("?key=" + quote(key, safe="") + "#access-queue", quote=True)
    return {"statusCode": 200, "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store"},
            "body": (f'<html><body style="font-family:Arial,sans-serif;max-width:560px;margin:40px auto">'
                     f'<p>{escape(msg)}</p><p><a href="{back}">Back to the brief</a></p></body></html>')}


def _daq_invite(s3, ses, email, pid, item, people, iso):
    """Send the Partner Desk invitation to one intermediary row, then drop the item
    (no Pipeline write, not declined) and record the invite in 'intermediaries'."""
    if (isinstance(item, dict) and item.get("accredited") == "intermediary") or not _daq_is_broker(pid, people):
        return _daq_page(DAQ_INVITE_REFUSED_MSG)
    subject, text = _daq_invite_text(_daq_invite_first(pid, item, people))
    try:
        _daq_ses_send(ses, email, subject, text)
    except Exception as e:
        print(f"access-queue: invitation email failed ({type(e).__name__})")
        return _daq_page(DAQ_INVITE_FAILED_MSG)
    print("access-queue: invitation email sent")
    try:
        q = _daq_read(s3, DAQ_QUEUE_KEY)
        qi = q.get("items") if isinstance(q.get("items"), dict) else {}
        inter = q.get("intermediaries") if isinstance(q.get("intermediaries"), dict) else {}
        qi.pop(email, None)
        prev = inter.get(email) if isinstance(inter.get(email), dict) else {}
        inter[email] = dict(prev, email=email, person_id=(str(pid) if pid else prev.get("person_id")),
                            invited=True, invited_at=iso)
        _daq_write(s3, DAQ_QUEUE_KEY, dict(q, items=qi, intermediaries=inter,
                                           declined=q.get("declined") if isinstance(q.get("declined"), dict) else {}))
    except Exception as e:
        print(f"access-queue: invitation sent but the queue could not be saved ({type(e).__name__})")
        return _daq_page("Invitation sent, but the queue could not be updated.")
    return _daq_page(DAQ_INVITE_SENT_MSG)


def _daq_ask(s3, ses, jwt, email, pid, item, people, iso, auto=False):
    """Email one investor row asking for more information, set Weekly Newsletter to Confirm
    when blank, then park the item (asked_at). No Investor Level change, never 'declined'."""
    if (isinstance(item, dict) and item.get("accredited") == "intermediary") or _daq_is_broker(pid, people):
        return _daq_page(DAQ_ASK_REFUSED_MSG)
    # Automatic: decided by the count (the item may have been rewritten by a new request).
    reminder = _daq_asked_state(item)
    if reminder and _daq_ts(iso) - _daq_ts(item.get("asked_at")) < DAQ_REMIND_GAP:
        return _daq_page(f"Already asked on {str(item.get('asked_at'))[:10]}. You can remind them again tomorrow.")
    first = _daq_invite_first(pid, item, people)
    close_url = ""
    if auto:
        try:
            reminder = bool(_daq_log_entry(_daq_read(s3, DAQ_ASK_LOG_KEY), email, item).get("count"))
        except Exception as e:
            print(f"access-queue: ask log unreadable ({type(e).__name__})")
            return _daq_page(DAQ_ASK_FAILED_MSG)
        close_url = _daq_close_url(email)
    subject, text = _daq_remind_text(first) if reminder else _daq_ask_text(first)
    if close_url:
        text = _daq_with_close(text, close_url)
    try:
        _daq_log_sent(s3, email, item, iso)
    except Exception as e:
        print(f"access-queue: ask log save failed ({type(e).__name__})")
        return _daq_page(DAQ_ASK_FAILED_MSG)
    try:
        _daq_ses_send(ses, email, subject, text, close_url)
    except Exception as e:
        print(f"access-queue: ask email failed ({type(e).__name__})")
        return _daq_page(DAQ_ASK_FAILED_MSG)
    print("access-queue: ask email sent")
    newsletter = _daq_newsletter_confirm(pid, jwt)
    print(f"access-queue: ask newsletter {newsletter}")
    try:
        q = _daq_read(s3, DAQ_QUEUE_KEY)
        qi = q.get("items") if isinstance(q.get("items"), dict) else {}
        cur = dict(qi.get(email)) if isinstance(qi.get(email), dict) else dict(item or {}, email=email)
        cur.update(asked_count=_daq_ask_count(cur) + 1, asked_at=iso, asked_newsletter=newsletter,
                   auto_asked=auto)
        cur.pop("snoozed_until", None)
        cur.pop("snoozed_at", None)
        qi[email] = cur
        _daq_write(s3, DAQ_QUEUE_KEY, dict(q, items=qi))
    except Exception as e:
        print(f"access-queue: ask sent but the queue could not be saved ({type(e).__name__})")
        return _daq_page("Email sent, but the queue could not be updated.")
    if newsletter not in ("set to Confirm", "left as is"):
        return _daq_page(f"{DAQ_ASK_SENT_MSG} Weekly Newsletter: {newsletter}.")
    key = os.environ.get("BRIEF_PAGE_KEY", "")
    return {"statusCode": 303, "headers": {"Location": "?key=" + quote(key, safe="") + "#access-queue",
                                           "Cache-Control": "no-store"}, "body": ""}


def _daq_put_level(pid, level, jwt):
    """Pipeline PUT of Investor Level for one person. Returns the HTTP status (200 = ok)."""
    try:
        res = call_pipeline_api("PUT", f"/people/{pid}.json",
                                {"person": {"custom_fields": {DAQ_IL_FIELD: level}}}, jwt=jwt or get_jwt())
    except Exception as e:
        res = {"status": type(e).__name__}
    return res.get("status")


def _daq_add_approved(s3, pid, now, iso):
    """Append pid to deal-gate/approved.json (entries older than DAQ_APPROVED_KEEP pruned)."""
    approved = _daq_read(s3, DAQ_APPROVED_KEY)
    keep = {}
    for k, v in approved.items():
        try:
            if now - datetime.fromisoformat(str(v)).timestamp() <= DAQ_APPROVED_KEEP:
                keep[k] = v
        except (TypeError, ValueError):
            continue
    keep[str(pid)] = iso
    _daq_write(s3, DAQ_APPROVED_KEY, keep)


# ── Domain auto-approval (trades decides, this Lambda executes) ─────────────────
# trades' access form evaluates the domain rule (another cleared person at the same
# corporate domain vouches) and POSTs act=auto_approve here behind the page key.
# Same path as Approve: Pipeline Investor Level = Substantive FIRST (failure = nothing
# else changes and trades queues the request as usual), then approved.json, a Pipeline
# note, the item recorded under queue.json "auto_approved" (never the pending "items")
# and the existing approval email. The brief lists auto_approved for 7 days.
DAQ_AUTO_KEEP = 7 * 86400
DAQ_AUTO_FIELDS = ("first_name", "last_name", "country", "employer", "accredited", "linkedin", "from",
                   "details_at", "domain", "voucher_id", "voucher_name", "voucher_level")
DAQ_NOTE_CATEGORY = 69759


def _daq_json(status, data):
    return {"statusCode": status, "headers": {"Content-Type": "application/json", "Cache-Control": "no-store"},
            "body": json.dumps(data)}


def _daq_auto_note(domain, voucher_name, voucher_id, level):
    return (f"Deal access auto-approved: email domain {domain} matches {voucher_name} "
            f"(person id {voucher_id}), Investor Level {level}.")


def _daq_recent_auto(queue, now):
    """{email: record} of auto-approvals in the last DAQ_AUTO_KEEP seconds."""
    auto = queue.get("auto_approved") if isinstance(queue.get("auto_approved"), dict) else {}
    out = {}
    for e, rec in auto.items():
        if not isinstance(rec, dict):
            continue
        try:
            if now - datetime.fromisoformat(str(rec.get("auto_approved_at"))).timestamp() <= DAQ_AUTO_KEEP:
                out[e] = rec
        except (TypeError, ValueError):
            continue
    return out


def _daq_auto_approve(f, s3, jwt, now, ses):
    """act=auto_approve from trades. JSON {"ok": bool, ...}; ok is True only after the
    Pipeline write succeeded. Never logs the address or names."""
    email = (f.get("email") or "").strip().lower()
    pid = (f.get("person_id") or "").strip()
    rec = {k: str(f.get(k) or "").strip()[:200] for k in DAQ_AUTO_FIELDS}
    if (not email or "@" not in email or not pid.isdigit() or not rec["voucher_id"].isdigit()
            or rec["voucher_id"] == pid or not rec["domain"] or not email.endswith("@" + rec["domain"])):
        return _daq_json(400, {"ok": False, "reason": "bad request"})
    iso = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        queue = _daq_read(s3, DAQ_QUEUE_KEY)
    except Exception as e:
        print(f"access-queue: auto-approve refused, queue unreadable ({type(e).__name__})")
        return _daq_json(200, {"ok": False, "reason": "queue unreadable"})
    declined = queue.get("declined") if isinstance(queue.get("declined"), dict) else {}
    if email in declined:
        print("access-queue: auto-approve refused (declined address)")
        return _daq_json(200, {"ok": False, "reason": "declined"})
    if _daq_is_broker(pid, _daq_people(s3)):
        print("access-queue: auto-approve refused (broker record)")
        return _daq_json(200, {"ok": False, "reason": "broker"})
    status = _daq_put_level(pid, DAQ_IL_SUBSTANTIVE, jwt)
    if status != 200:
        print(f"access-queue: auto-approve Pipeline write failed ({status})")
        return _daq_json(200, {"ok": False, "reason": "pipeline"})
    try:
        call_pipeline_api("POST", "/notes.json", {"note": {
            "content": _daq_auto_note(rec["domain"], rec["voucher_name"] or "(no name)", rec["voucher_id"],
                                      rec["voucher_level"] or "(unknown)"),
            "note_category_id": DAQ_NOTE_CATEGORY, "person_id": int(pid)}}, jwt=jwt or get_jwt())
    except Exception as e:
        print(f"access-queue: auto-approve note failed ({type(e).__name__})")
    saved = True
    try:
        _daq_add_approved(s3, pid, now, iso)
        q = _daq_read(s3, DAQ_QUEUE_KEY)
        qi = q.get("items") if isinstance(q.get("items"), dict) else {}
        qi.pop(email, None)
        auto = _daq_recent_auto(q, now)
        auto[email] = dict(rec, email=email, person_id=pid, auto_approved_at=iso)
        _daq_write(s3, DAQ_QUEUE_KEY, dict(q, items=qi, auto_approved=auto,
                                           declined=q.get("declined") if isinstance(q.get("declined"), dict) else {}))
    except Exception as e:
        saved = False
        print(f"access-queue: auto-approve S3 write failed ({type(e).__name__})")
    print("access-queue: auto-approved one entry")
    emailed = _daq_send_approval_email(ses, email, rec["first_name"], rec["from"])
    return _daq_json(200, {"ok": True, "emailed": emailed, "saved": saved})


def _handle_access_queue_post(event, s3=None, jwt=None, now=None, ses=None):
    """POST ?view=access-queue (page key already checked): approve / decline one item."""
    f = _daq_form(event)
    act = (f.get("act") or "").strip()
    email = (f.get("email") or "").strip().lower()
    if act == "auto_approve":
        return _daq_auto_approve(f, s3, jwt, time.time() if now is None else now, ses)
    if act not in ("approve", "decline", "remove", "invite", "snooze", "wake", "ask", "replied") or not email:
        return _daq_page("Nothing changed: unknown request.")
    now = time.time() if now is None else now
    iso = datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="seconds")
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        queue = _daq_read(s3, DAQ_QUEUE_KEY)
    except Exception as e:
        print(f"access-queue: queue unreadable ({type(e).__name__})")
        return _daq_page("Nothing changed: the queue could not be read.")
    items = queue.get("items") if isinstance(queue.get("items"), dict) else {}
    declined = queue.get("declined") if isinstance(queue.get("declined"), dict) else {}
    if act == "invite":
        invited = _daq_invited_at(queue, email, now)
        if invited:
            return _daq_page(f"Already invited on {invited[:10]}.")
    if act == "remove" and email not in items and email in (queue.get("auto_approved") or {}):
        # Auto-approved list: Remove only takes the row off the list (no Pipeline write, no email).
        try:
            auto = dict(queue.get("auto_approved") or {})
            auto.pop(email, None)
            _daq_write(s3, DAQ_QUEUE_KEY, dict(queue, auto_approved=auto))
        except Exception as e:
            print(f"access-queue: auto-approved removal failed ({type(e).__name__})")
            return _daq_page("Nothing changed: the list could not be saved.")
        key = os.environ.get("BRIEF_PAGE_KEY", "")
        return {"statusCode": 303, "headers": {"Location": "?key=" + quote(key, safe="") + "#access-queue",
                                               "Cache-Control": "no-store"}, "body": ""}
    if email not in items:
        return _daq_page("Nothing changed: that entry is no longer in the queue.")
    if act in ("snooze", "replied") and not _daq_log_stop(
            s3, email, "snoozed" if act == "snooze" else "replied", iso):
        return _daq_page("Nothing changed: the automatic emails could not be stopped. Please try again.")
    if act in ("snooze", "wake", "replied"):
        # Queue-only: no Pipeline write, no email, never 'declined'.
        it = dict(items[email]) if isinstance(items[email], dict) else {"email": email}
        if act == "snooze":
            it["snoozed_until"] = datetime.fromtimestamp(now + DAQ_SNOOZE_DAYS * 86400,
                                                         timezone.utc).isoformat(timespec="seconds")
            it["snoozed_at"] = iso
        elif act == "replied":
            it["replied_at"] = iso
        else:
            it.pop("snoozed_until", None)
            it.pop("snoozed_at", None)
        items[email] = it
        try:
            _daq_write(s3, DAQ_QUEUE_KEY, dict(queue, items=items))
        except Exception as e:
            print(f"access-queue: {act} S3 write failed ({type(e).__name__})")
            return _daq_page("Nothing changed: the queue could not be saved.")
        print(f"access-queue: {act} one entry")
        key = os.environ.get("BRIEF_PAGE_KEY", "")
        return {"statusCode": 303, "headers": {"Location": "?key=" + quote(key, safe="") + "#access-queue",
                                               "Cache-Control": "no-store"}, "body": ""}
    item = dict(items[email])
    people = _daq_people(s3)
    pid, _name, _co, _lvl = _daq_resolve(email, item, people)
    if act == "invite":
        return _daq_invite(s3, ses, email, pid, item, people, iso)
    if act == "ask":
        return _daq_ask(s3, ses, jwt, email, pid, item, people, iso)
    if act == "decline" and _daq_person_cleared(pid, people):
        _daq_drop_items(s3, [email])
        return _daq_page(DAQ_ALREADY_CLEARED_MSG)
    if act in ("approve", "remove") and _daq_is_broker(pid, people):
        if act == "approve":
            return _daq_page(DAQ_INTERMEDIARY_MSG)
        _daq_drop_items(s3, [email])          # no email, no Pipeline write, not declined
        key = os.environ.get("BRIEF_PAGE_KEY", "")
        return {"statusCode": 303, "headers": {"Location": "?key=" + quote(key, safe="") + "#access-queue",
                                               "Cache-Control": "no-store"}, "body": ""}
    if act == "remove":
        return _daq_page("Nothing changed: unknown request.")
    if act == "approve" and not pid:
        return _daq_page("Not approved: this person is not in the CRM yet.")
    if pid:
        status = _daq_put_level(pid, DAQ_IL_SUBSTANTIVE if act == "approve" else DAQ_IL_HOLD, jwt)
        if status != 200:
            print(f"access-queue: {act} Pipeline write failed ({status})")
            return _daq_page(f"Nothing changed: Pipeline did not accept the update ({status}).")
    try:
        if act == "approve":
            _daq_add_approved(s3, pid, now, iso)
        items.pop(email, None)
        if act == "decline":
            declined[email] = iso
        _daq_write(s3, DAQ_QUEUE_KEY, dict(queue, items=items, declined=declined))
    except Exception as e:
        print(f"access-queue: {act} S3 write failed ({type(e).__name__})")
        return _daq_page(f"Pipeline was updated, but the queue could not be saved ({type(e).__name__}). "
                         "Try again; the Pipeline value is already set.")
    print(f"access-queue: {act}d one entry")
    _daq_log_stop(s3, email, "approved" if act == "approve" else "declined", iso)
    if act == "approve":
        first = str(item.get("first_name") or "").strip()
        if not first:
            real = _daq_real_name(_name)
            first = real.split()[0] if real else ""
        if not _daq_send_approval_email(ses, email, first, item.get("from")):
            return _daq_page("Approved. The approval email could not be sent.")
    key = os.environ.get("BRIEF_PAGE_KEY", "")
    return {"statusCode": 303, "headers": {"Location": "?key=" + quote(key, safe="") + "#access-queue",
                                           "Cache-Control": "no-store"}, "body": ""}


# ── Approve / decline link from the "Access request" email ────────────────────
# trades emails Chad ?view=access-approve&t=<token> and stores sha256(token) on the queue
# item ('link_hash', 'link_at'). GET only shows the request (mail scanners open links, so
# opening must never approve anyone); the buttons POST and run the queue's own Approve /
# Decline. The token reaches one item only, and these pages never contain the page key.
DAQ_LINK_TTL = 30 * 86400
_DAQ_LINK_TOKEN = re.compile(r"^[0-9a-f]{64}$")
DAQ_LINK_GONE_MSG = "This request has already been handled, or the link has expired."


def _daq_link_page(title, inner, status=200):
    return {"statusCode": status,
            "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store",
                        "Referrer-Policy": "no-referrer", "X-Robots-Tag": "noindex, nofollow",
                        "X-Frame-Options": "DENY"},
            "body": ('<!doctype html><html><head><meta charset="utf-8">'
                     '<meta name="viewport" content="width=device-width,initial-scale=1">'
                     f'<title>{escape(title)}</title></head>'
                     '<body style="font-family:Arial,sans-serif;max-width:560px;margin:40px auto;padding:0 16px">'
                     f'<h2 style="font-size:20px">{escape(title)}</h2>{inner}</body></html>')}


def _daq_link_item(queue, token, now):
    """(email, item) whose stored link_hash matches the token and is not expired; else (None, None)."""
    want = hashlib.sha256(token.encode()).hexdigest()
    items = queue.get("items") if isinstance(queue.get("items"), dict) else {}
    for email, it in items.items():
        if not isinstance(it, dict) or not hmac.compare_digest(str(it.get("link_hash") or "").encode(), want.encode()):
            continue
        try:
            if now - datetime.fromisoformat(str(it.get("link_at"))).timestamp() <= DAQ_LINK_TTL:
                return email, it
        except (TypeError, ValueError):
            pass
        break
    return None, None


def _handle_access_approve(event, params, method, s3=None, jwt=None, now=None, ses=None):
    """?view=access-approve&t=<token>: GET shows one request, POST approves / declines it."""
    token = str(params.get("t") or "")
    if not _DAQ_LINK_TOKEN.match(token):
        return {"statusCode": 403, "body": "Forbidden"}
    now = time.time() if now is None else now
    try:
        s3 = s3 or boto3.client("s3", region_name=S3_REGION)
        email, item = _daq_link_item(_daq_read(s3, DAQ_QUEUE_KEY), token, now)
    except Exception as e:
        print(f"access-approve: queue unreadable ({type(e).__name__})")
        return _daq_link_page("Access request", "<p>The queue could not be read. Please try again.</p>")
    if not email:
        return _daq_link_page("Access request", f"<p>{escape(DAQ_LINK_GONE_MSG)}</p>")
    people = _daq_people(s3)
    act = (_daq_form(event).get("act") or "").strip() if method == "POST" else ""
    if act in ("approve", "decline"):
        # Record created after the form was sent: link it first, as the brief does.
        _daq_catch_up(s3, {email: dict(item)}, people, now, jwt)
        if _daq_person_cleared(_daq_resolve(email, item, people)[0], people):
            _daq_drop_items(s3, [email])
            return _daq_link_page("Access request", f"<p>{escape(DAQ_ALREADY_CLEARED_MSG)}</p>")
        from urllib.parse import urlencode
        r = _handle_access_queue_post({"body": urlencode({"act": act, "email": email})},
                                      s3=s3, jwt=jwt, now=now, ses=ses)
        if r.get("statusCode") == 303:
            return (_daq_link_page("Approved", f"<p>{escape(email)} now has access and has been emailed a link.</p>")
                    if act == "approve" else
                    _daq_link_page("Declined", f"<p>{escape(email)} was set to Hold. Nothing was sent.</p>"))
        # Message only: the queue's own page links back with the page key.
        m = re.search(r"<p>(.*?)</p>", str(r.get("body") or ""), re.S)
        return _daq_link_page("Access request", f"<p>{m.group(1) if m else 'Nothing changed.'}</p>")
    pid, name, company, level = _daq_resolve(email, item, people)
    form_name = " ".join(x for x in (str(item.get("first_name") or "").strip(),
                                     str(item.get("last_name") or "").strip()) if x)
    li = _daq_linkedin(item.get("linkedin"))

    def link(url):
        return f'<a href="{escape(url, quote=True)}" target="_blank" rel="noopener noreferrer">{escape(url)}</a>'

    rows = [("Email", escape(email)), ("Country", escape(str(item.get("country") or ""))),
            ("Employer", escape(str(item.get("employer") or company or ""))),
            ("LinkedIn", link(li) if li else ""),
            ("Accredited", escape(DAQ_ACCREDITED.get(item.get("accredited"), ""))),
            ("Investor Level", escape(level)),
            ("Pipeline", link(f"https://app.pipelinecrm.com/people/{pid}") if pid else "")]
    table = "".join(f'<tr><td style="padding:4px 16px 4px 0;color:#6b7280">{k}</td><td>{v or "(not given)"}</td></tr>'
                    for k, v in rows)

    def btn(a, label, color):
        return (f'<button type="submit" name="act" value="{a}" style="padding:12px 28px;font-size:16px;'
                f'border:1px solid {color};background:{color};color:#fff;border-radius:6px;cursor:pointer;'
                f'margin:0 10px 0 0">{label}</button>')

    return _daq_link_page(
        f"Access request: {form_name or _daq_real_name(name) or email}",
        f'<table style="font-size:15px">{table}</table>'
        f'<form method="post" action="?view=access-approve&amp;t={token}" style="margin:24px 0 0">'
        f'{btn("approve", "Approve", "#15803d")}{btn("decline", "Decline", "#b91c1c")}</form>'
        '<p style="font-size:13px;color:#6b7280">Approve sets Investor Level to Substantive and emails them a link '
        'to the deal. Decline sets Hold and sends nothing.</p>')


def handle_http_request(event):
    params = event.get("queryStringParameters") or {}
    _method = ((event.get("requestContext") or {}).get("http") or {}).get("method", "GET")
    _meta = _http_meta(event)
    if isinstance(params, dict) and params.get("view") == "click":
        if params.get("hp"):
            return _handle_mailer_honeypot(params, _meta)
        if params.get("co"):
            return _handle_mailer_click_co(params, _method, _meta)
        return _handle_mailer_click(params, _method, _meta)
    if isinstance(params, dict) and params.get("view") == "daily":
        return _handle_daily_signup(params, _method, _meta)
    if isinstance(params, dict) and params.get("view") == "unsub":
        return _handle_weekly_unsub(params, _method, _meta)
    if isinstance(params, dict) and params.get("view") == "pd-event":
        return _handle_pd_event(event, _method, _meta)
    if isinstance(params, dict) and params.get("view") == "access-close":
        return _handle_access_close(params, _method)
    if isinstance(params, dict) and params.get("view") == "access-approve":
        return _handle_access_approve(event, params, _method)
    key = params.get("key") if isinstance(params, dict) else None
    expected = os.environ.get("BRIEF_PAGE_KEY")
    if not expected or key != expected:
        return {"statusCode": 403, "body": "Forbidden"}

    if params.get("view") == "restricted":
        return _render_restricted_page(params)

    if params.get("view") == "clicks":
        return _render_clicks_page(params)

    if params.get("view") == "pd-access-rebuild":
        return _render_pd_access_rebuild()

    method = ((event.get("requestContext") or {}).get("http") or {}).get("method", "GET")
    if method == "POST" and params.get("view") == "access-queue":
        return _handle_access_queue_post(event)
    if method == "POST":
        try:
            body = json.loads(event.get("body") or "{}")
        except Exception:
            body = {}
        if body.get("action") == "crm_post":
            return _handle_crm_post(body)
        if body.get("action") == "crm_snooze":
            return _handle_crm_snooze(body)
        if body.get("action") == "crm_delete":
            return _handle_crm_delete(body)
        if body.get("action") == "crm_confirm_pps":
            return _handle_crm_confirm(body)
        if body.get("action") == "row_done":
            return _handle_row_done(body)
        if body.get("action") == "todo":
            return _handle_todo(body)
        if body.get("action") == "lead_email":
            return _handle_lead_email(body)
        if body.get("action") == "mailer_test":
            return _handle_mailer_test(body)
        if body.get("action") == "mailer_send":
            return _handle_mailer_send(body)
        if body.get("action") == "mailer_send_precheck":
            return _bulk_precheck(body, "weekly", True)
        if body.get("action") == "news_save":
            return _handle_news_save(body)
        if body.get("action") == "news_test":
            return _handle_news_test(body)
        if body.get("action") == "news_send":
            return _handle_news_send(body)
        if body.get("action") == "news_send_precheck":
            return _bulk_precheck(body, "news", False)
        if body.get("action") == "mailer_select":
            ids = {str(x) for x in (body.get("deal_ids") or [])
                   if str(x).isdigit() or str(x).startswith("c:")}
            _save_mailer_selection(ids)
            return {"statusCode": 200,
                    "headers": {"Content-Type": "application/json"},
                    "body": json.dumps({"ok": True, "count": len(ids)})}
        return {"statusCode": 400,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps({"ok": False, "error": "unknown action"})}

    # TEMP SEED ROUTE — remove once the update queue has real scanner data.
    if params.get("seed") == "xsight":
        _seed_key = ("https://www.prnewswire.com/news-releases/xsight-labs-raises-more-than-300-million-at-2-8-billion-valuation-to-power-next-generation-ai-and-cloud-networks-302838293.html"
                     "|138329336")
        _seed_items = _load_pending_updates()
        _seed_items[_seed_key] = {
            "company": "Xsight",
            "co_id": 138329336,
            "headline": "Xsight Labs Raises More than $300 Million at $2.8 Billion Valuation to Power Next-Generation AI and Cloud Networks",
            "url": "https://www.prnewswire.com/news-releases/xsight-labs-raises-more-than-300-million-at-2-8-billion-valuation-to-power-next-generation-ai-and-cloud-networks-302838293.html",
            "date": "2026-07-30",
            "catalyst": "Closed $300.0M round Jul '26 - details pending",
            "round_series": None,
            "valuation_usd": 2800000000,
            "valuation_basis": "post",
            "raise_amount_usd": 300000000,
            "pps_usd": None,
            "cur_lr_val": None,
            "cur_lr_pps": None,
            "cur_lr_date": None,
            "cur_lr_series": None,
            "found_at": "2026-08-03",
            "status": "pending",
        }
        try:
            boto3.client("s3").put_object(
                Bucket=S3_BUCKET, Key="pending-updates.json",
                Body=json.dumps({"items": _seed_items}, ensure_ascii=False).encode("utf-8"),
                ContentType="application/json",
            )
            return {"statusCode": 200,
                    "headers": {"Content-Type": "text/plain"},
                    "body": f"Seeded. Queue now has {len(_seed_items)} item(s)."}
        except Exception as e:
            return {"statusCode": 500,
                    "headers": {"Content-Type": "text/plain"},
                    "body": f"Seed failed: {e}"}

    if params.get("view") == "unflag":
        pid_raw = str(params.get("pid") or "").strip()
        if not pid_raw.isdigit():
            return {"statusCode": 400, "body": "pid required"}
        _s3u = boto3.client("s3", region_name=S3_REGION)
        try:
            _obj = _s3u.get_object(Bucket=S3_BUCKET, Key=_SCANNER_SET_KEY)
            _data = json.loads(_obj["Body"].read())
        except Exception:
            _data = {}
        _day = _scanner_day_key()
        _pids = [p for p in _data.get(_day, []) if str(p) != pid_raw]
        _data[_day] = _pids
        if isinstance(_data.get(_SCANNER_EVENTS_KEY), dict):
            _data[_SCANNER_EVENTS_KEY].pop(pid_raw, None)
        if isinstance(_data.get(_SCANNER_LEGACY_KEY), dict):
            _data[_SCANNER_LEGACY_KEY] = {d: [p for p in v if str(p) != pid_raw]
                                          for d, v in _data[_SCANNER_LEGACY_KEY].items()}
        _s3u.put_object(Bucket=S3_BUCKET, Key=_SCANNER_SET_KEY,
                        Body=json.dumps(_data).encode("utf-8"), ContentType="application/json")
        try:
            _s3u.delete_object(Bucket=S3_BUCKET, Key="ip-velocity/" + str(params.get("ip") or "").replace(":", "_") + ".json")
        except Exception:
            pass
        return {"statusCode": 200, "headers": {"Content-Type": "text/plain; charset=utf-8"},
                "body": "Person " + pid_raw + " removed from today's scanner list. Remaining flagged today: " + str(len(_pids))}

    if params.get("view") == "news":
        pid_raw = str(params.get("pid") or "").strip()
        pid = int(pid_raw) if pid_raw.isdigit() else MAILER_PREVIEW_PID
        return _render_news_composer(pid)

    if params.get("view") == "mailer" and not params.get("list"):
        pid_raw = str(params.get("pid") or "").strip()
        pid = int(pid_raw) if pid_raw.isdigit() else MAILER_PREVIEW_PID
        return _render_mailer_composer(pid)

    if params.get("view") == "mailer":
        sid = str(params.get("search") or "").strip()
        if sid.isdigit():
            return _render_mailer_page(int(sid))
        return _render_mailer_page()

    body_html, _date_str, _counts = _build_brief_html(interactive=True)
    return {
        "statusCode": 200,
        "headers": {"Content-Type": "text/html; charset=utf-8"},
        "body": body_html,
    }


def lambda_handler(event, context):
    # Scheduled restricted-issuers rebuild: must return before any brief/mailer routing.
    if isinstance(event, dict) and event.get("action") == "build_restricted":
        return refresh_restricted()

    http = (event.get("requestContext") or {}).get("http")
    if http:
        return handle_http_request(event)

    body_html, date_str, counts = _build_brief_html(interactive=False)
    subject = f"Daily Brief — {date_str}"

    ses = boto3.client("ses", region_name=SES_REGION)
    resp = ses.send_email(
        Source=FROM_ADDR,
        Destination={"ToAddresses": TO_ADDRS},
        Message={
            "Subject": {"Data": subject, "Charset": "UTF-8"},
            "Body": {"Html": {"Data": body_html, "Charset": "UTF-8"}},
        },
    )

    try:
        build_partner_desk_access(boto3.client("s3", region_name=S3_REGION))
    finally:
        refresh_restricted(daily=True)
        _daq_auto_ask_run(time_left=getattr(context, "get_remaining_time_in_millis", None))

    return {
        "statusCode": 200,
        "message_id": resp.get("MessageId"),
        "counts": counts,
    }
