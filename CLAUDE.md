# daily-brief

## Deal access queue: domain auto-approval
- POST ?view=access-queue act=auto_approve (from trades' access form, behind BRIEF_PAGE_KEY): `_daq_auto_approve` = the Approve path (`_daq_put_level` Substantive FIRST, `_daq_add_approved`) + Pipeline note + queue.json `auto_approved` {email: {..., voucher_id, voucher_name, voucher_level, domain, auto_approved_at}} (never `items`; declined addresses and broker records refused) + `_daq_send_approval_email`. JSON reply; ok only after the Pipeline write. The brief lists `auto_approved` from the last 7 days below the pending queue ("Auto-approved (last 7 days)"), read-only; Remove only drops the row.

## Deal access queue: approve link in the email
- `?view=access-approve&t=<token>` (link in trades' "Access request" email; no page key). `_handle_access_approve` matches sha256(token) to `link_hash` on one queue item (30 days from `link_at`). GET only displays; it must NEVER approve (mail scanners open links). The Approve / Decline buttons POST and reuse `_handle_access_queue_post`. These pages must never contain BRIEF_PAGE_KEY. Tests: `tests/test_access_approve_link.py`.

## Deal access queue: "Ask for more info" bell
- Investor rows (not brokers) get a bell before Approve. It opens the shared in-page pop-up (`daq-invite-modal`, act from the button's `data-act`) showing `_daq_ask_text`. Send = POST act=ask -> `_daq_ask`: one SES email (same From / Reply-To / BCC / signature as the other queue emails) asking for LinkedIn, accreditation details or the IQF (natural + entity links), then `_daq_newsletter_confirm`: Weekly Newsletter `custom_label_3775335` -> Confirm 6613673 ONLY when blank (never overwrites Subscribed / Hold / Unsubscribed), then the item gets `asked_at` + `asked_newsletter` and stays in `items` (so trades' signup never re-adds it), parked under "Awaiting access: asked for LinkedIn or IQF" (Approve / Decline) until `last_at` or `details_at` is newer than `asked_at`. No Investor Level change, never `declined`. Email failure = nothing changes. Parked rows have their own bell (same act=ask): `_daq_ask` sends `_daq_remind_text` instead, refused within `DAQ_REMIND_GAP` (20h) of `asked_at`; `asked_count` counts the emails.

## Deal access queue: automatic requests (live Dec 27 2026, Chad's decision)
- `_daq_auto_ask_run` runs in the scheduled brief invocation (after the brief email, never on HTTP). First request 1 day after `first_at`, reminders 3 / 7 / 21 days after the first request, then never again. People first asked before the log existed get ONE reminder. `DAQ_AUTO_ASK = False` turns it off.
- `deal-gate/ask-log.json` {email: {count, series_at, last_at, stop, stop_at}} is the source of truth, NOT queue.json: trades rewrites items on a new self-confirm and re-adds dropped ones, and neither may restart a series. The count is saved BEFORE sending. Never delete the log.
- Stops: Approve, Decline, Snooze, "They replied" (act=replied, also moves the row back to the main list), the close link, a LinkedIn or new details on the form. Live Pipeline check before each send (`_daq_live_block`: Investor Level, IQF, Email Status, broker). Anything unreadable = nothing sent. Max 15 a run.
- `?view=access-close&t=` = the "Close my request" link: GET shows a button, only POST closes. No address in the URL, no Pipeline write.
- Automatically emailed firm addresses stay in the main list; free-mail ones are parked (`_daq_parked`). Tests: `tests/test_auto_ask.py`.

## Mailer clicks: sellers checking prices are not buyers (Chad, Dec 28 2026)
- `_click_seller_reason(s3, person, co_name)` runs before any click writes a Buy Interest. Not recorded when the person sells that company (Sell Interest, own Sell deal at any stage, a colleague's live Sell deal) or only sells (IQF Unnecessary, or Sell deals with no Buy deal and no Buy Interest anywhere). Their own Buy deal in the company always wins. A Holding alone does not block (investors add to positions). deals.json unreadable = not recorded.
- The weekly's company link ("N Buyers - Make an offer") is the sellers' button: it NEVER writes a Buy Interest. The news mailer's `&m=1` info request still can.
- Chad still gets the alert, tagged "[Seller]". An existing Buy Interest is never removed by a click. Tests: `tests/test_click_seller.py`.

## Weekly mailer: live bids (Chad, Dec 29 2026)
- "Live bids" table above "Buy orders": ticked Buy deals (Firm / Inquiry, visible) with a price or size, confirmed (4012491) or created in the last 90 days (`BID_FRESH_DAYS`; never updated_at). Re-checked at send time. Shows price, size and structure; the buyer's name appears only in the composer.
- A company shown as a bid is dropped from the "N Buyers" list. The link is the company "Make an offer" link, so it never records a Buy Interest. Tests: `tests/test_weekly_bids.py`.

## Letter layout + website links (Chad, Dec 29 2026)
- News content with `"letter": true` renders `_render_letter_email`: intro text, signature, a "Relevant Deals" list (`company`, optional `headline`, `deal_id`), disclosure, unsubscribe link. No title, buttons or Daily Highlight.
- A paragraph that is just `[[deals]]` puts the deals in a shaded box there (rows by item `group`, optional `box_title` / `box_note`) instead of the closing "Relevant Deals" list. No marker = unchanged.
- An item with `email_co` + `"website": true` links with `&w=1`: opens the company's site from the fixed `CO_WEBSITES` list (never a URL from the link) and counts as a Buy Interest under the same rules as `&m=1`. Used for UFORCE, whose deal is Interested-only.

## Offer layout + skip list (Chad, Dec 29 2026)
- News content with `"flyer": {title, paragraphs, sections, terms, risks, button, sources}` renders `_render_flyer_email`: one deal (`items` = exactly one `deal_id`), tracked "See the deal" button. `**bold**` is the only markup; everything else is escaped. `_news_content_error` checks it on save.
- `"skip_person_ids": [...]` in the news content = people this news send must never reach (e.g. they said no to defense in Pipeline). Counted as excluded in the precheck and archive. Tests: `tests/test_flyer.py`.

## Restricted issuers refresh
- `refresh_restricted` rebuilds `restricted-issuers.json` in the daily brief run (~5am Kyiv) and before every bulk send (Chad, Dec 27 2026: daily is fine, no hourly schedule; `{"action": "build_restricted"}` still works by hand). Chad is emailed when a company is added or removed, or when the daily refresh fails.
- Mailers: `_is_no_solicit` covers the GC list and the restricted list (composer, weekly, news, clicks). `_restricted_send_gate` re-reads the flags before every bulk send and refuses the send if they can't be checked.

## SECURITY RULES — MANDATORY (read before any change)

This repo is PUBLIC, and so are its GitHub Actions logs. Secrets have leaked from Chad's repos 5-6 times. Never again.

1. No secret value ever goes in code, tests, docs, comments, commit messages, PR text or logs. That includes API keys, admin keys, HMAC/signing secrets, tokens, passwords, and any URL containing `key=`, `token=` or `sso=`. Secrets come from `os.environ[...]` (Lambda environment variables) or `s3://pipeline-token/` only. Tests use obvious fakes like `"test-key"`.
2. Every `aws lambda ...` command in a workflow must end with `> /dev/null`. Lambda API responses include every environment variable, and the logs are public. Never print the environment (`printenv`, `env`, `set -x`, or `print(os.environ)`).
3. Never log or print a secret, even partially, or a request URL that carries one.
4. `.github/scripts/secret_guard.py` runs automatically before every `git commit` and `git push` (via `.claude/settings.json`), and again in CI. If it blocks you, remove the secret and move the value to an environment variable. NEVER bypass, weaken, delete or skip the guard, and never use `--no-verify` or `secret-guard: allow` to get past it without Chad's explicit approval.
5. A new secret needs Chad to add a Lambda environment variable first. Tell him the exact variable name. Code that reads it ships after that.
6. Before finishing, run `python3 .github/scripts/secret_guard.py --tree` and report the result.
7. NEVER build anything that asks for, collects, uploads, stores, emails or processes client identity data — tax IDs, SSNs, passports, driver's licenses, other government IDs, or dates of birth. Chad does not want or need it; identity verification is handled by Rainmaker's own forms. If a task seems to need it, stop and ask Chad.
