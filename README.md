# AI Dev Brief

A daily, curated email digest of AI-developer news — model releases, SDK updates, agent
tooling, research, and open-source projects — covering the previous 24 hours.

**Python 3.9+** · **stdlib only** · **Linux/macOS** · **Apache-2.0** · **09:30 IST daily**

## Overview

`digest.py` runs a scheduled job (default: **09:30 Asia/Kolkata**) that collects items from
RSS/Atom feeds, GitHub release APIs, GitHub Search, Hacker News, and free web-search
endpoints; filters to a strict 24-hour window using verified publication timestamps;
scores each item against a deterministic inclusion gate; dedupes across sources; renders
an HTML email plus a plain-text alternative; sends it through Resend (HTTPS) or SMTP; and
records every run in a local SQLite ledger.

No third-party dependencies. No API keys for search. No DB server. Secrets never appear
in code, logs, or the database.

## Features

- **Discovery** — 28 RSS/Atom feeds (official lab blogs, arXiv, technical publications,
  Medium tags/publications, Reddit), 12 GitHub release watches, GitHub Search, Hacker
  News, and web-search scraping (Google News RSS, Bing News RSS, DuckDuckGo Lite).
  Discovery-tier candidates are candidates only — they never auto-include.
- **Strict curation** — verified timestamps only; undated items are dropped. An
  deterministic scorer gates inclusion (release, model, dev-tool, agent, and research
  signals add points; business/opinion signals are penalised). Cross-source dedupe
  by URL hash, normalised title, and story fingerprint, with primary coverage winning
  ties. Fewer, higher-quality items beat padded items.
- **Email** — responsive HTML (680px, dark-navy header, type badges, featured top story)
  plus a plain-text alternative. Resend HTTPS API is the preferred sender; SMTP is the
  fallback when Resend is not configured.
- **Reliability** — a single-file SQLite ledger (`state/digest.db`, WAL mode) records
  digest date, window, trigger, attempt number, delivery status, error category, and
  item count. A flock file lock prevents overlapping runs. Bounded retries and timeouts
  everywhere. Uncertain deliveries are recorded, not blindly retried.
- **Recovery** — Hermes cron catch-up (grace 1440 minutes) plus a systemd `--user` hook
  (`catchup.py`) that runs on every VM start/resume: a same-day miss produces one
  current digest; a later-date resume records intermediate dates as `skipped` with no
  stale backlog emailed.

## Pipeline

```
sources.json
   |
   +-> collect (feeds, GitHub releases, HN, GitHub Search, web search)
   |
   +-> 24h window gate (verified timestamps only; undated dropped)
   |
   +-> score + inclusion gate (tier-specific thresholds, signal penalties)
   |
   +-> dedupe (URL hash / title / story fingerprint, primary wins)
   |
   +-> classify + render (HTML and plain text, max 12 items)
   |
   +-> send (Resend HTTPS primary, SMTP fallback)
   |
   +-> ledger update (SQLite: runs, seen_items)
```

## Requirements

- **Python 3.9+** (`zoneinfo` is used for timezone conversion)
- **Linux or macOS** — `digest.py` uses `fcntl` file locking
- **Network egress** on port 443 (HTTPS)
- **No third-party packages** — standard library only

## Quick start

```bash
cd /path/to/ai-digest
cp config.example.env .env      # copy the template to .env
chmod 600 .env                  # keep secrets out of git
python3 digest.py --dry-run     # collect + render; sends nothing
python3 digest.py --send        # send via Resend/SMTP env config
```

## Configuration

Secrets are read only from environment variables or the `.env` file (mode 600).
Values are never logged.

| Variable | Purpose | Default / notes |
| --- | --- | --- |
| `RESEND_API_KEY` | Resend HTTPS sender (preferred) | Required for HTTPS send |
| `RESEND_FROM` | Resend sender address | Falls back to `MAIL_FROM`, then `onboarding@resend.dev` |
| `MAIL_TO` / `DIGEST_TO` | Recipient address | Required |
| `MAIL_FROM` / `DIGEST_FROM` | Sender address | Required for SMTP send |
| `SMTP_HOST` | SMTP host | Required when SMTP is used |
| `SMTP_PORT` | SMTP port | Default `587` |
| `SMTP_USER` / `SMTP_USERNAME` | SMTP login user | Optional (no auth if unset) |
| `SMTP_PASS` / `SMTP_PASSWORD` | SMTP password | Optional (no auth if unset) |
| `SMTP_TLS` | Enable TLS | Default `1` |
| `DIGEST_TIMEZONE` | Local timezone | Default `Asia/Kolkata` |
| `AI_DIGEST_DIR` | Base directory for state/logs/output | Defaults to the script directory |
| `AI_DIGEST_ENV` | Path to the `.env` file | Defaults to `AI_DIGEST_DIR/.env` |
| `DIGEST_MOCK_SEND` | Test hook only (`ok`/`fail`/`uncertain`) | Must never be set in production |
| `DIGEST_DATE_OVERRIDE` | Test/catch-up override (YYYY-MM-DD) | Must never be set in production |
| `DIGEST_TRIGGER` | Trigger override (`scheduled`/`catchup`/`manual`) | Set by the catch-up script |
| `DIGEST_SEND` | Send flag (`1`) | Equivalent to `--send` |

## Usage

```bash
# Collect + render, never send
python3 digest.py --dry-run

# Send via Resend/SMTP
python3 digest.py --send

# Catch-up decision only; sends nothing
python3 catchup.py --dry-run

# Run catch-up pipeline (only fires if today's 09:30 digest is missed and unsent)
python3 catchup.py --send

# Override the digest date for tests/catch-up
python3 digest.py --send --digest-date 2026-12-14
```

Exit codes:

| Code | Meaning |
| --- | --- |
| `0` | Success, or a run that did not attempt delivery (dry run / no config) |
| `2` | Delivery failure (rejected or uncertain) |

## Scheduling

### Hermes cron

```bash
hermes cron create --name ai-digest --timezone Asia/Kolkata --catch-up on \
  --grace-minutes 1440 --script ai_digest.py --no-agent "30 9 * * *"
```

`~/.hermes/scripts/ai_digest.py` is a copy of `digest.py` and must be re-synced after
each edit: `cp /path/to/ai-digest/digest.py ~/.hermes/scripts/ai_digest.py`.

### systemd `--user` catch-up hook

```bash
systemctl --user enable --now ai-dev-brief-catchup.service
systemctl --user disable --now ai-dev-brief-catchup.service
```

The unit (`ai-dev-brief-catchup.service`) runs `catchup.py` at every start/resume of
the user session. Disable it safely with the command above.

## State and logs

| File | Purpose |
| --- | --- |
| `state/digest.db` | SQLite ledger (WAL): `runs` and `seen_items` tables |
| `state/seen.json` | Dedupe store (URL hash → timestamp), kept in sync from the DB |
| `state/last_run.json` | Last-run summary (compatibility) |
| `state/run.lock` | Flock file lock preventing overlapping runs |
| `logs/digest.log` | Structured JSON-lines log of every event |
| `output/digest-*.{txt,html}` | Rendered digest outputs |

The `runs` table records: `run_id`, `digest_date`, `window_start`, `window_end`,
`trigger_reason`, `status`, `attempt_no`, `email_status`, `email_ts`, `error_category`,
`items_emailed`, `created_ts`, `updated_ts`. No secrets are stored in the database or
logs.

## Scoring

Items are included only if they pass the inclusion test: a specific new release/update
in the last 24 hours, a concrete developer action (try/build/evaluate/monitor), and a
credible source URL. Thresholds vary by source tier:

| Tier | Threshold | Sources |
| --- | --- | --- |
| `primary` | 5 | Official lab/platform blogs, docs/changelogs, GitHub releases, arXiv |
| `discovery` | 6 | Technical publications/blogs, web search |
| `community` | 8 | Reddit, Hacker News, GitHub Search |

Release, model, dev-tool, agent, action, research, and GitHub-release signals add
points; business/opinion signals are penalised. Business news is admitted only when it
carries a concrete developer deliverable (release + dev-tool/model signal), and is
suppressed from the main cards rather than rendered as a separate section.

## Coverage and limitations

- Free web-search endpoints can rate-limit (429) or bot-check (202/CAPTCHA); failures
  are logged coverage gaps, never silently treated as "no news".
- Reddit `old.reddit.com` RSS intermittently returns an HTML interstitial; the gap is
  logged and `parse_feed` yields zero items then.
- GitHub APIs are unauthenticated and rate-limited; adoption/star claims are never
  inferred.
- Anthropic and DeepMind RSS currently return 404 in this environment; failures are
  logged, not fatal.
- Undated items are dropped and never presented as new; community items are labelled
  as community-reported.
- Email delivery is "provider-accepted = delivered"; SMTP/HTTPS email has no exactly-once
  guarantee, so uncertain attempts are recorded, not retried blindly.
- No single system searches "the entire internet". Coverage is the feeds in
  `sources.json` plus GitHub, HN, Reddit, and web-search endpoints above.

## Security

- Secrets (`RESEND_API_KEY`, SMTP credentials, `MAIL_TO`/`MAIL_FROM`) live only in
  `.env` (mode 600, git-ignored) or environment variables — never in code, logs, or
  the database.
- Resend error details are redacted before logging.
- The database starts empty on purpose: pre-ledger real sends are recorded only in
  `logs/digest.log` and `state/seen.json`.

## License

Apache-2.0. See `LICENSE`.