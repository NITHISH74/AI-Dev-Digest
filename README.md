# AI Dev Brief

A daily AI-developer news digest that runs on a Linux VM (InstaBox) and sends one
email at **09:30 Asia/Kolkata** covering the previous 24 hours.

## What it does
- **Discovery**: 28 RSS/Atom feeds (official lab blogs, Medium tags/publications,
  Reddit, technical publications), 12 GitHub release watches, GitHub Search,
  Hacker News, plus web-search scraping (Google News RSS, Bing News RSS,
  DuckDuckGo Lite). Discovery-tier sources never auto-include.
- **Strict curation**: verified 24h timestamps only; deterministic inclusion
  scorer (release + model/devtool/agent/research signals, business/opinion
  penalties); cross-source dedupe preferring primary sources; fewer items
  beat padded items.
- **Email**: responsive HTML (680px, dark-navy header, type badges, featured
  top story) + plain-text alternative. Sent via Resend HTTPS API (SMTP ports
  are egress-blocked on the VM; SMTP fallback retained in code).
- **Tracking**: local SQLite ledger (`state/digest.db`, WAL) records digest
  date, window, trigger (scheduled/catch-up), attempt count, delivery status
  and errors. Seen-item dedupe persists across restarts. No DB server needed.
- **Missed-run recovery**: Hermes cron catch-up (grace 1440 min) plus a
  systemd `--user` startup/resume hook (`catchup.py`): same-day miss -> one
  current digest; later resume -> intermediate dates recorded `skipped`, no
  stale backlog emailed. The VM never wakes itself; catch-up runs after resume.

## Layout
- `digest.py` — collector, scorer, renderer, Resend/SMTP sender, SQLite ledger
- `catchup.py` — startup/resume missed-run reconciler
- `sources.json` — documented source list + coverage limitations
- `ai-dev-brief-catchup.service` — systemd --user unit for catchup.py
- `config.example.env` — env template (copy real values into `.env`, mode 600)

## Run
```bash
python3 digest.py --dry-run   # collect + render, sends nothing
python3 digest.py --send      # send via Resend/SMTP env config
python3 catchup.py --dry-run  # print catch-up decision only
```
Secrets (`RESEND_API_KEY`, SMTP credentials, `MAIL_TO`) live only in `.env`
(git-ignored) or environment variables — never in code, logs, or the DB.

## Scheduling (Hermes cron)
```bash
hermes cron create --name ai-digest --timezone Asia/Kolkata --catch-up on \
  --grace-minutes 1440 --script ai_digest.py --no-agent "30 9 * * *"
systemctl --user enable ai-dev-brief-catchup.service
```

## Limitations
- Free web-search endpoints can rate-limit/bot-check; failures are logged gaps.
- Reddit `old.reddit.com` RSS intermittently returns an HTML interstitial.
- GitHub APIs unauthenticated (rate-limited). Anthropic/DeepMind RSS 404 here.
- Email delivery is provider-accepted = delivered; no exactly-once guarantee
  exists in SMTP/HTTPS email — uncertain attempts are recorded, not retried blindly.
