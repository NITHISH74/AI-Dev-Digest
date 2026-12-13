AI Developer News Digest — operator notes
==========================================

STATUS: PAUSED. Job 99218bd91768 created but NOT active.
Nothing will send until a human resumes it and SMTP env vars are set.

Schedule (proposed/confirmed-in-job): daily 09:30 Asia/Kolkata (= 04:00 UTC)
Scheduler: Hermes cron (gateway PID checked via `hermes cron status`).
No system cron/crond exists on this VM. VM timezone is Etc/UTC; job pins Asia/Kolkata.
Catch-up: on — if VM/gateway is off at 09:30, runs once on return. Exact-time
delivery CANNOT be guaranteed while the VM may be paused/stopped. No wake API
is exposed here; VM is never kept busy to bypass idle limits.

Files
  /data/workspace/ai-digest/digest.py     collector/filter/dedupe/format/send (stdlib only)
  /data/workspace/ai-digest/sources.json  documented source list + limitations
  /data/workspace/ai-digest/config.example.env  template (never put real pass here)
  /data/workspace/ai-digest/state/seen.json     persistent dedupe ( /data survives stop per MACHINE.md )
  /data/workspace/ai-digest/state/last_run.json
  /data/workspace/ai-digest/logs/digest.log     structured JSON lines
  /data/workspace/ai-digest/output/digest-*.txt dry-run / standalone outputs
  ~/.hermes/scripts/ai_digest.py          COPY required by hermes cron (re-copy after edits:
                                            cp /data/workspace/ai-digest/digest.py ~/.hermes/scripts/ai_digest.py)

Manual run (no email)
  python3 /data/workspace/ai-digest/digest.py --dry-run

Resume / pause / remove
  hermes cron resume 99218bd91768
  hermes cron pause 99218bd91768
  hermes cron remove 99218bd91768
  hermes cron list ; hermes cron status ; hermes cron runs

Email (only after you set env vars on the VM / in Hermes .env — never in chat)
  SMTP_HOST, SMTP_PORT (587), SMTP_USER, SMTP_PASS, SMTP_TLS=1, DIGEST_FROM, DIGEST_TO
  Standalone send:  python3 /data/workspace/ai-digest/digest.py --send
  Without mail vars the script writes output/*.txt and prints the digest; no mail is sent.
  In Hermes agent mode the script stdout feeds the model for ranking/summarisation;
  if OmniRoute is unavailable, standalone mode still sends headline/link digest.

Reliability limits
- Fires only while VM + Hermes gateway are awake; catch-up covers misses, not exact time.
- Anthropic + DeepMind RSS currently 404 here (logged); other feeds/PR APIs cover48h window.
- Undated items dropped, never presented as new. Community items labelled as such.
- GitHub API unauthenticated/rate-limited. HN keyword-filtered, may include noise.

TRACKING (SQLite ledger, authoritative)
  state/digest.db  — runs(run_id, digest_date, window, trigger, status,
                     attempt_no, email_status, email_ts, error_category,
                     items_emailed) + seen_items mirror. WAL mode.
  state/seen.json  — legacy dedupe store, kept in sync from DB on each run.
  state/last_run.json — last-run summary (kept for compatibility).
  No DB server needed. No secrets stored in DB/logs/email.
  Production DB starts empty on purpose: the one pre-ledger real send
  (2026-12-13 10:59 UTC, Resend 200) predates it and is only in digest.log
  + seen.json. First scheduled run (2026-12-14 09:30) creates row 1.

CATCH-UP (missed 09:30 recovery)
  Hermes job 99218bd91768: catch_up=on, grace=1440 min (was ~2h default).
  Plus systemd --user service ai-dev-brief-catchup.service (enabled) ->
  catchup.py on every start/resume: same-day missed -> one current digest;
  later-date resume -> intermediate dates recorded 'skipped', no stale
  backlog emailed; already-delivered -> no-op. flock prevents overlap.
  Uncertain delivery (provider timeout): recorded 'uncertain', seen-state
  NOT advanced, retryable — SMTP/HTTPS email has no exactly-once guarantee;
  a retry after an uncertain attempt can duplicate if the first actually
  landed. Manual review of the DB row is advised before retrying those.
  Disable catch-up service: systemctl --user disable --now ai-dev-brief-catchup.service
  Disable Hermes catch-up:   hermes cron edit 99218bd91768 --catch-up off

MANUAL DRY RUN (sends nothing)
  env -u DIGEST_MOCK_SEND python3 /data/workspace/ai-digest/digest.py --dry-run
  env -u DIGEST_MOCK_SEND python3 /data/workspace/ai-digest/catchup.py --dry-run
  Note: clear AI_DIGEST_DIR/DIGEST_MOCK_SEND from your shell env if you set
  them for testing (they silently redirect state / mock the sender).

BROAD DISCOVERY (added 2026-12-13)
  Feeds (28): + Medium tags (artificial-intelligence, llm, generative-ai),
  Medium Towards Data Science, Reddit r/MachineLearning, r/artificial, r/LLMDevs.
  Web search (sources.json web_search): Google News RSS + Bing News RSS
  (4 queries, discovery-tier, must pass scorer) + DuckDuckGo Lite HTML
  scrape. No API key / no cost. Failures logged as coverage gaps
  (websearch_failed / websearch_botcheck). Cross-source dedupe by story
  fingerprint (norm_story_key); primary coverage wins ties.
  Limits: search endpoints can 429/bot-check; Reddit old.reddit often
  returns HTML interstitial (0 items, logged); GitHub unauthenticated
  rate limits hit during testing (403s logged). No system covers the
  entire internet — coverage is feeds+GitHub+HN+Reddit+web-search above.
