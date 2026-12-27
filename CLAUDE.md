# daily-brief

## Deal access queue: domain auto-approval
- POST ?view=access-queue act=auto_approve (from trades' access form, behind BRIEF_PAGE_KEY): `_daq_auto_approve` = the Approve path (`_daq_put_level` Substantive FIRST, `_daq_add_approved`) + Pipeline note + queue.json `auto_approved` {email: {..., voucher_id, voucher_name, voucher_level, domain, auto_approved_at}} (never `items`; declined addresses and broker records refused) + `_daq_send_approval_email`. JSON reply; ok only after the Pipeline write. The brief lists `auto_approved` from the last 7 days below the pending queue ("Auto-approved (last 7 days)"), read-only; Remove only drops the row.

## Deal access queue: approve link in the email
- `?view=access-approve&t=<token>` (link in trades' "Access request" email; no page key). `_handle_access_approve` matches sha256(token) to `link_hash` on one queue item (30 days from `link_at`). GET only displays; it must NEVER approve (mail scanners open links). The Approve / Decline buttons POST and reuse `_handle_access_queue_post`. These pages must never contain BRIEF_PAGE_KEY. Tests: `tests/test_access_approve_link.py`.

## Deal access queue: "Ask for more info" bell
- Investor rows (not brokers) get a bell before Approve. It opens the shared in-page pop-up (`daq-invite-modal`, act from the button's `data-act`) showing `_daq_ask_text`. Send = POST act=ask -> `_daq_ask`: one SES email (same From / Reply-To / BCC / signature as the other queue emails) asking for LinkedIn, accreditation details or the IQF (natural + entity links), then `_daq_newsletter_confirm`: Weekly Newsletter `custom_label_3775335` -> Confirm 6613673 ONLY when blank (never overwrites Subscribed / Hold / Unsubscribed), then the item gets `asked_at` + `asked_newsletter` and stays in `items` (so trades' signup never re-adds it), parked under "Awaiting access: asked for LinkedIn or IQF" (Approve / Decline) until `last_at` or `details_at` is newer than `asked_at`. No Investor Level change, never `declined`. Email failure = nothing changes. Parked rows have their own bell (same act=ask): `_daq_ask` sends `_daq_remind_text` instead, refused within `DAQ_REMIND_GAP` (20h) of `asked_at`; `asked_count` counts the emails. Manual only: nothing sends reminders on a schedule.

## SECURITY RULES — MANDATORY (read before any change)

This repo is PUBLIC, and so are its GitHub Actions logs. Secrets have leaked from Chad's repos 5-6 times. Never again.

1. No secret value ever goes in code, tests, docs, comments, commit messages, PR text or logs. That includes API keys, admin keys, HMAC/signing secrets, tokens, passwords, and any URL containing `key=`, `token=` or `sso=`. Secrets come from `os.environ[...]` (Lambda environment variables) or `s3://pipeline-token/` only. Tests use obvious fakes like `"test-key"`.
2. Every `aws lambda ...` command in a workflow must end with `> /dev/null`. Lambda API responses include every environment variable, and the logs are public. Never print the environment (`printenv`, `env`, `set -x`, or `print(os.environ)`).
3. Never log or print a secret, even partially, or a request URL that carries one.
4. `.github/scripts/secret_guard.py` runs automatically before every `git commit` and `git push` (via `.claude/settings.json`), and again in CI. If it blocks you, remove the secret and move the value to an environment variable. NEVER bypass, weaken, delete or skip the guard, and never use `--no-verify` or `secret-guard: allow` to get past it without Chad's explicit approval.
5. A new secret needs Chad to add a Lambda environment variable first. Tell him the exact variable name. Code that reads it ships after that.
6. Before finishing, run `python3 .github/scripts/secret_guard.py --tree` and report the result.
7. NEVER build anything that asks for, collects, uploads, stores, emails or processes client identity data — tax IDs, SSNs, passports, driver's licenses, other government IDs, or dates of birth. Chad does not want or need it; identity verification is handled by Rainmaker's own forms. If a task seems to need it, stop and ask Chad.
