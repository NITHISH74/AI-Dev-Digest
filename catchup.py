#!/usr/bin/env python3
"""VM startup/resume catch-up hook for AI Dev Brief.

Installed as a systemd --user service (WantedBy=default.target) so it runs
after every VM start/resume when the user session starts. It never wakes the
VM itself and never sends stale backlog:

- Today past 09:30 Asia/Kolkata and not yet delivered -> run the normal
  pipeline once (`digest.py --catchup-check`, trigger=catchup).
- Before 09:30, or already delivered -> no-op (exit 0).
- Resume on a later date -> skipped intermediate dates are recorded in the
  SQLite ledger; only today's current-24h digest runs.

Disable safely:  systemctl --user disable --now ai-dev-brief-catchup.service
Re-enable:       systemctl --user enable --now ai-dev-brief-catchup.service
Manual dry check: python3 catchup.py --dry-run   (decides, sends nothing)
"""
import argparse, json, os, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ.setdefault("AI_DIGEST_DIR", str(HERE))

import digest as D  # noqa: E402

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="print decision only; run/send nothing")
    ap.add_argument("--digest-date", default="", help="override today (tests only)")
    args = ap.parse_args()
    D.load_env_file()
    decision = D.catchup_reconcile(digest_date_override=args.digest_date)
    print(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "event": "catchup_decision", **decision}))
    D.log("catchup_decision", action=decision.get("action"), reason=decision.get("reason"),
          digest_date=decision.get("digest_date"), skipped=decision.get("skipped_dates"))
    if decision.get("action") != "run_today" or args.dry_run:
        return 0
    cmd = [sys.executable, str(HERE / "digest.py"), "--catchup-check"]
    if args.digest_date:
        cmd += ["--digest-date", args.digest_date]
    env = dict(os.environ)
    if os.environ.get("DIGEST_MOCK_SEND"):
        env["DIGEST_MOCK_SEND"] = os.environ["DIGEST_MOCK_SEND"]
    p = subprocess.run(cmd, env=env, timeout=600)
    return p.returncode

if __name__ == "__main__":
    raise SystemExit(main())
