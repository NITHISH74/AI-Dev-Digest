#!/usr/bin/env python3
"""
AI developer news digest: collect (24h) -> dedupe -> rank -> format -> email.

Design:
- Stdlib only. RSS/Atom via xml.etree, GitHub releases + HN via public JSON APIs.
- Strict 24h window by publication/update timestamp where available; undated items dropped.
- Persistent seen-state on /data (survives stop/restart per MACHINE.md).
- Lock file prevents overlapping runs. Timeouts + bounded retries. Structured JSON logs.
- Email via SMTP env vars (SMTP_HOST/PORT/USER/PASS, DIGEST_FROM/TO). Secrets read from
  env only, never logged. Without SMTP_* set: writes digest to output/ and (under Hermes
  cron --no-agent) prints it to stdout for delivery - no mail is sent.
- Model ranking/summarisation: when run under `hermes cron` (agent mode) this script's
  stdout is injected into the agent prompt and Hermes/OmniRoute ranks/summarises it.
  Standalone (--send) sends a headline/link digest if the model endpoint is unavailable.
"""
import argparse, email.utils, fcntl, hashlib, html, json, os, re, smtplib, sqlite3, sys, time, uuid
import urllib.request, urllib.error, urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path

BASE = Path(os.environ.get("AI_DIGEST_DIR", "/data/workspace/ai-digest"))
STATE = BASE / "state"; LOGS = BASE / "logs"; OUT = BASE / "output"
LOCK = STATE / "run.lock"
DB_PATH = STATE / "digest.db"
# Test/maintenance hooks (never set in production .env): DIGEST_MOCK_SEND=ok|fail|uncertain
MOCK_SEND = os.environ.get("DIGEST_MOCK_SEND", "")
DIGEST_DATE_OVERRIDE = os.environ.get("DIGEST_DATE_OVERRIDE", "")  # YYYY-MM-DD local date, tests only
TRIGGER_OVERRIDE = os.environ.get("DIGEST_TRIGGER", "")  # scheduled|catchup|manual (catchup script sets it)
TZNAME = os.environ.get("DIGEST_TIMEZONE", "Asia/Kolkata")
WINDOW_H = 24
MAX_ITEMS = 12
KEYWORDS = ("llm", "model", "api", "agent", "inference", "sdk", "framework",
            "rag", "benchmark", "eval", "coding", "copilot", "transformer",
            "diffusion", "fine-tun", "vector", "vllm", "router", "prompt")

# --- Persistent run/delivery ledger (SQLite, single file on /data) ---------
# Authoritative for: per-date delivery status, attempt counts, duplicate
# prevention. seen.json remains the dedupe store (URL hash -> ts) and is only
# advanced after a confirmed send. No secrets are ever stored here.

def db_connect():
    STATE.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(DB_PATH), timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    con.execute("""CREATE TABLE IF NOT EXISTS runs(
        run_id TEXT PRIMARY KEY, digest_date TEXT NOT NULL,
        window_start TEXT, window_end TEXT,
        trigger_reason TEXT, status TEXT NOT NULL,
        attempt_no INTEGER NOT NULL DEFAULT 1,
        email_status TEXT, email_ts TEXT, error_category TEXT,
        items_emailed INTEGER, created_ts TEXT NOT NULL, updated_ts TEXT NOT NULL)""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_runs_date ON runs(digest_date, created_ts)")
    con.execute("""CREATE TABLE IF NOT EXISTS seen_items(
        item_id TEXT PRIMARY KEY, url TEXT NOT NULL, digest_date TEXT NOT NULL,
        sent_ts TEXT NOT NULL)""")
    con.commit()
    return con

def db_delivered(digest_date, con=None):
    own = con is None
    con = con or db_connect()
    try:
        row = con.execute("SELECT email_ts FROM runs WHERE digest_date=? AND email_status='accepted' ORDER BY created_ts DESC LIMIT 1", (digest_date,)).fetchone()
        return bool(row and row[0])
    finally:
        if own: con.close()

def db_start_run(digest_date, window_start, window_end, trigger):
    con = db_connect()
    run_id = uuid.uuid4().hex[:16]
    now = datetime.now(timezone.utc).isoformat()
    n = con.execute("SELECT COUNT(*) FROM runs WHERE digest_date=?", (digest_date,)).fetchone()[0]
    con.execute("INSERT INTO runs(run_id,digest_date,window_start,window_end,trigger_reason,status,attempt_no,created_ts,updated_ts) VALUES(?,?,?,?,?,'running',?,?,?)",
                (run_id, digest_date, window_start, window_end, trigger, n + 1, now, now))
    con.commit(); con.close()
    return run_id

def db_finish_run(run_id, status, email_status=None, error_category=None, items_emailed=None):
    con = db_connect()
    now = datetime.now(timezone.utc).isoformat()
    con.execute("UPDATE runs SET status=?, email_status=COALESCE(?,email_status), email_ts=CASE WHEN ?='accepted' THEN ? ELSE email_ts END, error_category=?, items_emailed=COALESCE(?,items_emailed), updated_ts=? WHERE run_id=?",
                (status, email_status, email_status, now, error_category, items_emailed, now, run_id))
    con.commit(); con.close()

def db_record_skipped(digest_date, reason="vm_unavailable_no_backlog"):
    """Record a past date we deliberately will not email (no stale backlog)."""
    con = db_connect()
    now = datetime.now(timezone.utc).isoformat()
    exists = con.execute("SELECT run_id FROM runs WHERE digest_date=? ORDER BY created_ts DESC LIMIT 1", (digest_date,)).fetchone()
    if exists:
        con.execute("UPDATE runs SET status='skipped', error_category=?, updated_ts=? WHERE run_id=?", (reason, now, exists[0]))
    else:
        con.execute("INSERT INTO runs(run_id,digest_date,trigger_reason,status,attempt_no,error_category,created_ts,updated_ts) VALUES(?,?,?, ?,1,?,?,?)",
                    (uuid.uuid4().hex[:16], digest_date, "none", "skipped", reason, now, now))
    con.commit(); con.close()

def db_mark_seen(items_ids_urls, digest_date):
    con = db_connect()
    now = datetime.now(timezone.utc).isoformat()
    con.executemany("INSERT OR IGNORE INTO seen_items(item_id,url,digest_date,sent_ts) VALUES(?,?,?,?)",
                    [(i, u, digest_date, now) for i, u in items_ids_urls])
    con.commit(); con.close()

def local_now(now_utc):
    try:
        from zoneinfo import ZoneInfo
        return now_utc.astimezone(ZoneInfo(TZNAME))
    except Exception:
        return now_utc

def try_acquire_lock():
    """Return open file handle if lock acquired, else None."""
    try:
        fh = open(LOCK, "w")
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fh.write(str(os.getpid()))
        fh.flush()
        return fh
    except (OSError, IOError):
        return None

def release_lock(fh):
    try:
        if fh:
            fcntl.flock(fh, fcntl.LOCK_UN)
            fh.close()
    except Exception:
        pass

def log(event, **kw):
    rec = {"ts": datetime.now(timezone.utc).isoformat(), "event": event, **kw}
    line = json.dumps(rec, ensure_ascii=False)
    print(line, file=sys.stderr)
    try:
        LOGS.mkdir(parents=True, exist_ok=True)
        with open(LOGS / "digest.log", "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass

def fetch(url, timeout=15, retries=2):
    req = urllib.request.Request(url, headers={"User-Agent": "ai-digest/1.0 (+local)"})
    last = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = e
            if attempt < retries:
                time.sleep(1.5 ** attempt)
    raise last

def parse_date(s):
    if not s:
        return None
    s = s.strip()
    for fmt in ("%a, %d %b %Y %H:%M:%S %z", "%a, %d %b %Y %H:%M:%S %Z",
                "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"):
        try:
            d = datetime.strptime(s, fmt)
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    try:
        return email.utils.parsedate_to_datetime(s)
    except Exception:
        return None

def local_name(tag):
    return tag.rsplit("}", 1)[-1]

def parse_feed(raw):
    items = []
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        return items
    for el in root.iter():
        if local_name(el.tag) not in ("item", "entry"):
            continue
        title = link = date = summary = ""
        for c in el:
            n = local_name(c.tag)
            if n == "title":
                title = (c.text or "").strip()
            elif n == "link":
                link = (c.text or c.attrib.get("href", "")).strip()
            elif n in ("pubDate", "published", "updated"):
                if not date:
                    date = (c.text or "").strip()
            elif n in ("description", "summary", "content"):
                if not summary:
                    summary = (c.text or "").strip()
        if title and link:
            items.append({"title": title, "url": link, "date_raw": date,
                          "summary": summary[:500]})
    return items

def github_releases(repo):
    url = f"https://api.github.com/repos/{repo}/releases?per_page=5"
    try:
        data = json.loads(fetch(url))
    except Exception as e:
        log("github_fetch_failed", repo=repo, error=str(e)[:200])
        return []
    out = []
    for r in data if isinstance(data, list) else []:
        out.append({"title": f"{repo} {r.get('tag_name', 'release')}",
                    "url": r.get("html_url", ""), "date_raw": r.get("published_at", ""),
                    "summary": (r.get("name") or "")[:500]})
    return [i for i in out if i["url"]]

def hackernews():
    try:
        ids = json.loads(fetch("https://hacker-news.firebaseio.com/v0/topstories.json"))[:60]
    except Exception as e:
        log("hn_fetch_failed", error=str(e)[:200])
        return []
    out = []
    for i in ids:
        try:
            story = json.loads(fetch(f"https://hacker-news.firebaseio.com/v0/item/{i}.json"))
        except Exception:
            continue
        title = (story.get("title") or "")
        if story.get("url") and any(k in title.lower() for k in KEYWORDS):
            ts = story.get("time")
            out.append({"title": title, "url": story["url"],
                        "date_raw": datetime.fromtimestamp(ts, timezone.utc).isoformat() if ts else "",
                        "summary": "Community-reported on Hacker News."})
    return out

def load_seen():
    p = STATE / "seen.json"
    if p.exists():
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}

def save_seen(seen):
    STATE.mkdir(parents=True, exist_ok=True)
    tmp = STATE / "seen.json.tmp"
    tmp.write_text(json.dumps(seen, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, STATE / "seen.json")

# --- Inclusion scorer -------------------------------------------------------
# An item is included ONLY if it passes every inclusion-test question:
#  (1) specific new thing in last 24h  (2) directly about models/dev-tools/
#  agents/frameworks/practical AI eng  (3) a developer can try/build/evaluate/
#  monitor something because of it     (4) credible source URL.
# Scoring is deterministic and conservative; `why_matters()` below derives its
# sentence from the same matched signals, so excluded topics can never be
# dressed up by a generic template line.

RELEASE_WORDS = ("release", "released", "launch", "launches", "now available",
                 "ships", "shipped", "introducing", "general availability",
                 " ga ", "available today", "open-source", "open source",
                 "weights", "checkpoint", "api is now", "preview")
MODEL_WORDS = ("llm", "model", "multimodal", "vision-language", "reasoning model",
               "context window", "context length", "tokens", "benchmark",
               "parameter", "inference", "fine-tun", "quantiz")
DEVTOOL_WORDS = ("sdk", "api", "developer", "framework", "library", "cli",
                 "ide", "copilot", "code completion", "coding agent",
                 "deployment", "serving", "vllm", "ollama", "rag",
                 "vector database", "eval", "observability", "tracing",
                 "prompt", "mcp", "model context protocol")
AGENT_WORDS = ("agent", "multi-agent", "orchestrat", "tool use", "tool-use",
               "function call", "memory", "crewai", "langgraph", "autogen",
               "browser agent", "computer use")
ACTION_WORDS = ("try", "build with", "integrate", "migrate", "upgrade",
                "evaluate", "benchmark", "deploy", "self-host", "download",
                "available via", "available in", "available on", "pricing",
                "free", "open weights", "api access")
RESEARCH_WORDS = ("benchmark", "we show", "our method", "state-of-the-art",
                  "sota", "ablation", "dataset", "evaluation shows",
                  "outperform", "method")
# Hard-exclude signals: general business / policy / opinion with no concrete
# developer deliverable. Matched on title+summary; strong enough to sink an item
# unless it also carries a release + devtool/model signal (then it may survive
# as Business signal only, never a main card).
BUSINESS_WORDS = ("funding", "raises", "raised $", "valuation", "revenue",
                  "earnings", "stock", "shares fell", "market cap",
                  "acquisition", "acquires", "merger", "lawsuit", "sues",
                  "regulat", "lawmakers", "legislation", "policy debate",
                  "executive", "ceo ", "resign", "hired", "layoff",
                  "signed executive order", "data labeling", "contract paused",
                  "water and power", "environmental impact", "energy use")
OPINION_WORDS = ("opinion", "we think", "should we", "the future of ai is",
                 "will ai replace", "hot take", "essay:", "thoughts on")
MIN_SCORE = 6            # main list
MIN_SCORE_COMMUNITY = 8  # higher bar: popularity is not evidence
MIN_SCORE_PRIMARY = 5    # official source buys one point, never a free pass

def _hits(text, words):
    return [w for w in words if w in text]

def score_item(it):
    """Return (score, signals dict). Score gates inclusion; signals drive copy."""
    title = (it.get("title") or "").lower()
    summ = clean_text(it.get("summary", "")).lower()
    text = title + " " + summ
    sig = {
        "release": _hits(text, RELEASE_WORDS),
        "model": _hits(text, MODEL_WORDS),
        "devtool": _hits(text, DEVTOOL_WORDS),
        "agent": _hits(text, AGENT_WORDS),
        "action": _hits(text, ACTION_WORDS),
        "research": _hits(text, RESEARCH_WORDS) if it.get("source_type") == "research" else [],
        "business": _hits(text, BUSINESS_WORDS),
        "opinion": _hits(text, OPINION_WORDS),
        "github_release": (it.get("source") or "").lower().startswith("github "),
    }
    score = 0
    if sig["release"]: score += 3
    if sig["model"]: score += 2
    if sig["devtool"]: score += 2
    if sig["agent"]: score += 2
    if sig["action"]: score += 1
    if sig["research"]: score += 2
    if sig["github_release"]: score += 2
    tier = it.get("tier") or ("primary" if it.get("source_type") in ("official", "research") else
                              "community" if it.get("source_type") == "community" else "discovery")
    sig["tier"] = tier
    if tier == "primary": score += 1
    # Penalties: business/opinion signals without a concrete deliverable sink it.
    if sig["business"] and not (sig["release"] and (sig["devtool"] or sig["model"] or sig["github_release"])):
        score -= 6
    if sig["opinion"]:
        score -= 4
    # A bare feed headline with no release/dev signal is not news for a developer.
    if not (sig["release"] or sig["github_release"] or sig["research"]):
        score -= 3
    it["_score"] = score
    it["_signals"] = sig
    return score, sig

def passes_inclusion(it):
    """Inclusion test. Returns (keep, reason). Business-signal items are kept
    separately: they must still have release+dev relevance (handled by caller
    checking `_signals`); a pure business story never becomes a main card."""
    if not (it.get("url") or "").startswith("http"):
        return False, "no_url"
    if not it.get("date"):  # unverified date -> omit (24h rule never relaxed in code)
        return False, "undated"
    score, sig = score_item(it)
    tier = sig["tier"]
    bar = MIN_SCORE_PRIMARY if tier == "primary" else MIN_SCORE_COMMUNITY if tier == "community" else MIN_SCORE
    if score < bar:
        return False, f"score_{score}<{bar}"
    # Concrete-impact requirement: at least one of release/devtool/agent/research/github.
    if not (sig["release"] or sig["devtool"] or sig["agent"] or sig["research"] or sig["github_release"]):
        return False, "no_concrete_dev_signal"
    return True, "ok"

def classify(title, source_type, sig=None):
    t = title.lower()
    if source_type == "community":
        return "Community project"
    if sig and sig.get("research"):
        return "Research"
    isrel = sig.get("release") if sig else None
    if "release" in t or "launch" in t or "now available" in t or "ships" in t or (isrel and "available" in t):
        return "Released"
    if "update" in t or "updated" in t or "now supports" in t:
        return "Updated"
    if "paper" in t or "arxiv" in t or "research" in t or "study" in t or source_type == "research":
        return "Research"
    if source_type == "community":
        return "Community project"
    return "Announced"

def github_search_new(cfg, cutoff):
    """Discovery only: recently-created repos. Candidates, not inclusions —
    each must still pass score_item(); labels stay COMMUNITY PROJECT."""
    out = []
    gs = cfg.get("github_search") or {}
    date_str = cutoff.strftime("%Y-%m-%d")
    for q in gs.get("queries", []):
        url = "https://api.github.com/search/repositories?q=" + urllib.parse.quote(q.replace("{date}", date_str)) + "&sort=stars&order=desc&per_page=10"
        try:
            data = json.loads(fetch(url))
        except Exception as e:
            log("github_search_failed", error=str(e)[:200])
            continue
        for r in data.get("items", []) if isinstance(data, dict) else []:
            out.append({"title": f"{r.get('full_name','')} — {r.get('description') or ''}"[:160],
                        "url": r.get("html_url", ""),
                        "date_raw": r.get("created_at", ""),
                        "summary": (r.get("description") or "")[:500],
                        "source": "GitHub Search", "source_type": "community",
                        "tier": "community", "weight": 1})
    return [i for i in out if i["url"]]

def norm_story_key(title):
    """Coarse story fingerprint for cross-source dedupe: alphanumeric words."""
    words = re.findall(r"[a-z0-9]+", (title or "").lower())
    stop = {"the", "a", "an", "to", "of", "in", "on", "for", "and", "with", "is", "at", "by", "new", "ai"}
    return " ".join(w for w in words if w not in stop)[:120]

def web_search_candidates(cfg):
    """Broad web discovery: Google News RSS, Bing News RSS, DuckDuckGo Lite scrape.
    All are discovery-tier candidates ONLY — each must still pass the 24h gate
    and score_item(); primary coverage of the same story wins dedupe downstream.
    Free public endpoints, no API key/cost. Failures are logged coverage gaps."""
    out = []
    ws = cfg.get("web_search") or {}
    mx = int(ws.get("max_per_query", 12))
    for q in ws.get("queries", []):
        # Google News RSS
        try:
            url = "https://news.google.com/rss/search?q=" + urllib.parse.quote(q) + "&hl=en-US&gl=US&ceid=US:en"
            for it in parse_feed(fetch(url))[:mx]:
                it.update({"source": "Google News (web search)", "source_type": "publication",
                           "tier": "discovery", "weight": 1})
                out.append(it)
        except Exception as e:
            log("websearch_failed", engine="google_news", query=q[:40], error=str(e)[:160])
        # Bing News RSS
        try:
            url = "https://www.bing.com/news/search?q=" + urllib.parse.quote(q) + "&format=rss"
            for it in parse_feed(fetch(url))[:mx]:
                it.update({"source": "Bing News (web search)", "source_type": "publication",
                           "tier": "discovery", "weight": 1})
                out.append(it)
        except Exception as e:
            log("websearch_failed", engine="bing_news", query=q[:40], error=str(e)[:160])
    # DuckDuckGo Lite HTML scrape (stdlib html.parser via regex-free scan)
    try:
        from html.parser import HTMLParser
        class _A(HTMLParser):
            def __init__(self):
                super().__init__(); self.items = []; self._href = None; self._txt = []
            def handle_starttag(self, tag, attrs):
                if tag == "a":
                    self._href = dict(attrs).get("href"); self._txt = []
            def handle_data(self, d):
                if self._href: self._txt.append(d)
            def handle_endtag(self, tag):
                if tag == "a" and self._href:
                    t = " ".join("".join(self._txt).split())
                    if t and self._href.startswith("http") and "duckduckgo" not in self._href:
                        self.items.append((t, self._href))
                    self._href = None
        url = "https://lite.duckduckgo.com/lite/?q=" + urllib.parse.quote(" ".join(ws.get("queries", ["AI model release"])))
        raw = fetch(url)
        txt = raw.decode(errors="ignore")
        if "duckduckgo.com" in txt and ("result-link" in txt or "No results" in txt or "anomaly" in txt):
            log("websearch_botcheck", engine="duckduckgo_lite")
        else:
            p = _A(); p.feed(txt)
            seen_u = set()
            for t, href in p.items:
                if href in seen_u: continue
                seen_u.add(href)
                out.append({"title": t, "url": href, "date_raw": "",  # undated -> dropped by 24h gate unless exceptionally scored; kept explicit
                            "summary": "", "source": "DuckDuckGo web search",
                            "source_type": "publication", "tier": "discovery", "weight": 1})
                if len(seen_u) >= mx: break
    except Exception as e:
        log("websearch_failed", engine="duckduckgo_lite", error=str(e)[:160])
    log("websearch_collected", total=len(out))
    return out

def collect(cfg, cutoff):
    candidates = []
    for feed in cfg.get("feeds", []):
        try:
            raw = fetch(feed["url"])
            for it in parse_feed(raw):
                it.update({"source": feed["name"], "source_type": feed.get("type", "publication"),
                           "tier": feed.get("tier"), "weight": feed.get("weight", 1)})
                candidates.append(it)
        except Exception as e:
            log("feed_failed", source=feed.get("name"), url=feed.get("url"), error=str(e)[:200])
    for repo in cfg.get("github_repos", []):
        for it in github_releases(repo):
            it.update({"source": f"GitHub {repo}", "source_type": "official", "tier": "primary", "weight": 4})
            candidates.append(it)
    for it in hackernews():
        it.update({"source": "Hacker News", "source_type": "community", "tier": "community", "weight": 1})
        candidates.append(it)
    for it in github_search_new(cfg, cutoff):
        candidates.append(it)
    for it in web_search_candidates(cfg):
        candidates.append(it)
    log("collected", total=len(candidates))
    fresh, undated = [], 0
    for it in candidates:
        d = parse_date(it.get("date_raw", ""))
        if d is None:
            undated += 1
            continue
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        if cutoff <= d <= datetime.now(timezone.utc) + timedelta(minutes=5):
            it["date"] = d.isoformat()
            fresh.append(it)
    log("filtered_24h", kept=len(fresh), dropped_undated=undated)
    return fresh

def dedupe(items, seen):
    """Dedupe by URL hash + normalised title, preferring primary-source coverage
    of the same announcement, then highest score. Returns ranked survivors;
    caller enforces the inclusion bar so seen-state never hides a reject reason."""
    ranked = sorted(items, key=lambda x: (-(x.get("_score") or 0),
                                          0 if (x.get("_signals") or {}).get("tier") == "primary" else 1))
    out, keys, titles, stories = [], set(), set(), set()
    for it in ranked:
        key = hashlib.sha256(it["url"].strip().lower().encode()).hexdigest()
        norm_title = " ".join(it["title"].lower().split())[:80]
        story = norm_story_key(it["title"])
        if key in seen or key in keys or norm_title in titles or (story and story in stories):
            continue
        keys.add(key); titles.add(norm_title)
        if story: stories.add(story)
        it["id"] = key
        out.append(it)
    return out

def clean_text(s):
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = html.unescape(s)
    return " ".join(s.split()).strip()

def why_matters(it):
    """One concrete-impact sentence built from the item's own matched signals.
    No generic filler: if no concrete signal matched, say so plainly (item
    should normally have been excluded by passes_inclusion already)."""
    if "_signals" not in it:
        score_item(it)  # never render an unscored item with a template guess
    sig = it.get("_signals") or {}
    t = (it.get("title", "") + " " + clean_text(it.get("summary", ""))).lower()
    src = (it.get("source_type") or "").lower()
    if sig.get("github_release"):
        repo = (it.get("source") or "GitHub").replace("GitHub ", "")
        return f"New {repo} release to evaluate — skim its changelog for API/behaviour changes before upgrading a pinned dependency."
    if sig.get("research"):
        return "A citable technical result — check its benchmark setup/method before using the numbers to pick a model or approach."
    if any(k in t for k in ("security", "vulnerab", "attack", "privacy")):
        return "Affects how you build/operate AI systems — check whether your prompts, tools, or deployment need a control change."
    if sig.get("agent"):
        return "Agent tooling you can try: check its tool-use/memory/orchestration surface against your current agent stack."
    if sig.get("model") and sig.get("release"):
        return "A model you can evaluate today — compare its stated context/benchmarks/pricing against your current model before switching traffic."
    if sig.get("devtool") and sig.get("release"):
        return "A dev-tool release you can adopt: review breaking changes, then trial the new API/SDK surface in a branch."
    if sig.get("model"):
        return "Model capability/access change — verify the linked specs (context, availability, pricing) before planning an integration."
    if sig.get("agent"):
        return "Agent-framework signal worth tracking if you build agents — verify maturity in the linked repo/docs first."
    if src == "community":
        return "Community-reported lead only — verify the linked project/page yourself before relying on any claim."
    if it.get("label") in ("Released", "Updated"):
        return "Shipped change — open the source for the exact API/behaviour delta before adopting."
    return "Concrete detail is in the linked source — open it to judge fit for your stack."

BADGE_STYLES = {
    "Released": ("#eef2ff", "#3730a3", "#c7d2fe"),
    "Updated": ("#ecfdf5", "#065f46", "#a7f3d0"),
    "Announced": ("#fff7ed", "#9a3412", "#fed7aa"),
    "Research": ("#fdf4ff", "#86198f", "#f5d0fe"),
    "Community project": ("#f1f5f9", "#334155", "#cbd5e1"),
}

def esc(s):
    return html.escape(s or "", quote=True)

def fmt_date(iso):
    if not iso:
        return "date unavailable"
    try:
        d = datetime.fromisoformat(iso.replace("Z", "+00:00"))
        from zoneinfo import ZoneInfo
        return d.astimezone(ZoneInfo(TZNAME)).strftime("%d %b %Y, %H:%M")
    except Exception:
        return iso[:16]

def badge(label):
    bg, fg, bd = BADGE_STYLES.get(label, BADGE_STYLES["Announced"])
    return (f'<span style="display:inline-block;padding:2px 8px;border-radius:999px;'
            f'font-size:11px;font-weight:700;letter-spacing:.04em;text-transform:uppercase;'
            f'background:{bg};color:{fg};border:1px solid {bd};">{esc(label.upper())}</span>')

def card_html(it, featured=False):
    pad = "22px" if featured else "16px 18px"
    hsize = "22px" if featured else "17px"
    summ = clean_text(it.get("summary", ""))[:420]
    aid = esc(it.get("url", ""))
    title = esc(it.get("title", "Untitled"))
    return f'''
    <tr><td style="padding:0 0 14px 0;">
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#ffffff;border:1px solid #e2e8f0;border-radius:12px;">
        <tr><td style="padding:{pad};font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
          <div style="margin:0 0 8px 0;">{badge(it.get('label','Announced'))}
            <span style="font-size:12px;color:#64748b;">&nbsp; {esc(it.get('source',''))} &middot; {esc(fmt_date(it.get('date','')))} {esc(TZNAME)}</span></div>
          <h3 style="margin:0 0 8px 0;font-size:{hsize};line-height:1.3;color:#0f172a;font-weight:700;">{title}</h3>
          {"<p style='margin:0 0 8px 0;font-size:15px;line-height:1.55;color:#334155;'>" + esc(summ) + "</p>" if summ else ""}
          <p style="margin:0 0 10px 0;font-size:14px;line-height:1.5;color:#1e293b;"><strong style="color:#4f46e5;">Why it matters to you:</strong> {esc(why_matters(it))}</p>
          <p style="margin:0;"><a href="{aid}" style="color:#4f46e5;font-weight:700;text-decoration:none;font-size:14px;">Read source &rarr;</a></p>
        </td></tr>
      </table>
    </td></tr>'''

def format_digest_html(items, now_utc, window_text):
    try:
        from zoneinfo import ZoneInfo
        local = now_utc.astimezone(ZoneInfo(TZNAME))
    except Exception:
        local = now_utc
    date_str = local.strftime("%A, %d %B %Y")
    if not items:
        body_rows = '''<tr><td style="padding:4px 0 6px 0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
          <h2 style="margin:0 0 10px 0;font-size:19px;color:#0f172a;">No high-confidence updates today</h2>
          <p style="margin:0;font-size:15px;line-height:1.6;color:#475569;">No credible, developer-relevant AI updates were found in the last 24 hours. Nothing has been padded in to fill the digest &mdash; check back tomorrow.</p></td></tr>'''
    else:
        parts = [card_html(items[0], featured=True)]
        rest = items[1:]
        if rest:
            parts.append(f'''<tr><td style="padding:6px 0 10px 0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
              <h2 style="margin:0;font-size:16px;color:#0f172a;">More to explore</h2></td></tr>''')
            for it in rest[:11]:
                parts.append(card_html(it))
        body_rows = "\n".join(parts)
    return f'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AI Dev Brief | {esc(date_str)}</title></head>
<body style="margin:0;padding:0;background:#f8fafc;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f8fafc;">
<tr><td align="center" style="padding:20px 10px 28px 10px;">
<table role="presentation" width="680" cellpadding="0" cellspacing="0" style="width:100%;max-width:680px;background:#ffffff;border-radius:14px;overflow:hidden;border:1px solid #e2e8f0;">
<tr><td style="background:#0b1220;padding:26px 28px;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;">
  <div style="font-size:12px;letter-spacing:.14em;color:#93c5fd;font-weight:700;">AI DEVELOPER NEWSLETTER</div>
  <h1 style="margin:6px 0 4px 0;font-size:30px;line-height:1.15;color:#ffffff;">AI DEV BRIEF</h1>
  <div style="font-size:14px;color:#cbd5e1;">{esc(date_str)} &middot; Previous 24 hours</div>
</td></tr>
<tr><td style="padding:22px 22px 6px 22px;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0">{body_rows}</table>
</td></tr>
<tr><td style="padding:8px 28px 24px 28px;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;border-top:1px solid #e2e8f0;">
  <p style="margin:10px 0 4px 0;font-size:12px;line-height:1.6;color:#64748b;">Covered window: {esc(window_text)} ({esc(TZNAME)}).<br>
  Sources checked: official lab blogs &amp; release notes, GitHub releases, arXiv, Medium, Reddit, Hacker News, Google/Bing News &amp; web search (discovery-tier, primary sources preferred).</p>
  <p style="margin:0;font-size:12px;color:#94a3b8;">AI Dev Brief &middot; No tracking pixels &middot; Links go directly to original sources.</p>
</td></tr>
</table>
</td></tr></table>
</body></html>'''

def format_digest(items, now_utc, window_text=""):
    try:
        from zoneinfo import ZoneInfo
        local = now_utc.astimezone(ZoneInfo(TZNAME))
    except Exception:
        local = now_utc
    if not window_text:
        try:
            from zoneinfo import ZoneInfo
            start = (now_utc - timedelta(hours=WINDOW_H)).astimezone(ZoneInfo(TZNAME))
            window_text = f"{start.strftime('%d %b %Y %H:%M')} to {local.strftime('%d %b %Y %H:%M')}"
        except Exception:
            window_text = f"previous {WINDOW_H} hours"
    lines = [f"AI DEV BRIEF — {local.strftime('%A, %d %B %Y')}",
             f"Window: {window_text} ({TZNAME}); previous {WINDOW_H} hours", ""]
    if not items:
        lines.append("No high-confidence developer-relevant updates were found in the last 24 hours.")
        lines.append("")
        lines.append(f"Sources checked: official lab blogs & release notes, GitHub releases, arXiv, Medium, Reddit, Hacker News, Google/Bing News & web search (discovery-tier, primary sources preferred).")
        return "\n".join(lines)
    lines.append("TOP STORY")
    it = items[0]
    lines += [f"[{it['label'].upper()}] {it['title']}",
              f"Source: {it['source']} | {fmt_date(it.get('date',''))} {TZNAME}"]
    if clean_text(it.get("summary")):
        lines.append(clean_text(it["summary"])[:420])
    lines.append(f"Why it matters to you: {why_matters(it)}")
    lines.append(f"Read source: {it['url']}")
    lines.append("")
    lines.append("MORE TO EXPLORE")
    for it in items[1:]:
        lines.append(f"- [{it['label'].upper()}] {it['title']}")
        lines.append(f"  Source: {it['source']} | {fmt_date(it.get('date',''))} {TZNAME}")
        if clean_text(it.get("summary")):
            lines.append(f"  {clean_text(it['summary'])[:420]}")
        lines.append(f"  Why it matters to you: {why_matters(it)}")
        lines.append(f"  Read source: {it['url']}")
    lines.append("")
    lines.append(f"Covered window: {window_text} ({TZNAME}).")
    lines.append("Sources checked: official lab blogs & release notes, GitHub releases, arXiv, Medium, Reddit, Hacker News, Google/Bing News & web search (discovery-tier, primary sources preferred).")
    return "\n".join(lines)

def subject_line(items, now_utc):
    try:
        from zoneinfo import ZoneInfo
        date_str = now_utc.astimezone(ZoneInfo(TZNAME)).strftime("%d %b %Y")
    except Exception:
        date_str = now_utc.strftime("%d %b %Y")
    if items:
        top = clean_text(items[0].get("title", ""))[:70]
        return f"AI Dev Brief | {date_str} | {top}"
    return f"AI Dev Brief | {date_str} | No high-confidence updates in the last 24h"

def load_env_file(path=None):
    """Load SMTP_* / MAIL_* / DIGEST_* from a 0600 env file if env vars are absent. Never logs values."""
    p = Path(path or os.environ.get("AI_DIGEST_ENV", str(BASE / ".env")))
    if not p.exists():
        return
    try:
        for raw in p.read_text(encoding="utf-8").splitlines():
            raw = raw.strip()
            if not raw or raw.startswith("#") or "=" not in raw:
                continue
            k, v = raw.split("=", 1)
            k = k.strip().removeprefix("export ").strip()
            v = v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v
    except OSError:
        pass

def smtp_cfg():
    user = os.environ.get("SMTP_USERNAME") or os.environ.get("SMTP_USER") or os.environ.get("MAIL_FROM")
    pw = os.environ.get("SMTP_PASSWORD") or os.environ.get("SMTP_PASS")
    frm = os.environ.get("MAIL_FROM") or os.environ.get("DIGEST_FROM") or user
    to = os.environ.get("MAIL_TO") or os.environ.get("DIGEST_TO")
    host = os.environ.get("SMTP_HOST")
    port = os.environ.get("SMTP_PORT", "587")
    return host, port, user, pw, frm, to

def send_via_resend(subject, text_body, html_body):
    """HTTPS send via Resend. Returns True on 2xx. Key/from/to from env/file only, never logged."""
    import urllib.request as _ur, urllib.error as _ue
    key = os.environ.get("RESEND_API_KEY", "").strip()
    if not key:
        return None  # not configured -> caller falls back to SMTP
    frm = os.environ.get("RESEND_FROM") or os.environ.get("MAIL_FROM") or "onboarding@resend.dev"
    to = os.environ.get("MAIL_TO") or os.environ.get("DIGEST_TO") or ""
    payload = {"from": frm, "to": [to], "subject": subject, "text": text_body}
    if html_body:
        payload["html"] = html_body
    req = _ur.Request("https://api.resend.com/emails", data=json.dumps(payload).encode(),
                      headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json",
                               "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 AiDigest/1.0"},
                      method="POST")
    try:
        with _ur.urlopen(req, timeout=30) as r:
            body = r.read().decode()[:200]
            log("resend_sent", status=r.status)
            return True
    except _ue.HTTPError as e:
        try:
            detail = e.read().decode()[:300]
        except Exception:
            detail = ""
        log("resend_failed", status=e.code, detail=detail.replace(key, "[redacted]"))
        return False
    except Exception as e:
        log("resend_failed", error=str(e)[:200])
        return False

class UncertainDelivery(Exception):
    pass

def send_email(subject, text_body, html_body=None):
    """Returns True only when the provider accepted the message.
    Raises UncertainDelivery if acceptance cannot be confirmed (timeout after
    submit) — caller must NOT mark delivered or advance seen-state then."""
    if MOCK_SEND == "ok":
        log("mock_send", outcome="accepted")
        return True
    if MOCK_SEND == "fail":
        log("mock_send", outcome="rejected")
        return False
    if MOCK_SEND == "uncertain":
        log("mock_send", outcome="uncertain")
        raise UncertainDelivery("mock_uncertain")
    via = send_via_resend(subject, text_body, html_body)
    if via is not None:
        return via
    host, port_s, user, pw, frm, to = smtp_cfg()
    if not (host and frm and to):
        log("email_skipped_no_smtp_config")
        return False
    port = int(port_s)
    msg = EmailMessage()
    msg["Subject"] = subject; msg["From"] = frm; msg["To"] = to
    msg["Date"] = email.utils.format_datetime(datetime.now(timezone.utc))
    msg.set_content(text_body)
    if html_body:
        msg.add_alternative(html_body, subtype="html")
    with smtplib.SMTP(host, port, timeout=30) as s:
        s.ehlo()
        if os.environ.get("SMTP_TLS", "1") == "1":
            s.starttls()
            s.ehlo()
        if user and pw:
            s.login(user, pw)
        s.send_message(msg)
    log("email_sent", to_domain=(to.split("@")[-1] if "@" in to else "unknown"))
    return True

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="collect + write output, never send mail")
    ap.add_argument("--send", action="store_true", help="send via SMTP env vars (default off)")
    ap.add_argument("--catchup-check", action="store_true",
                    help="no-op unless today's 09:30 digest is missed & unsent; then runs normal pipeline once")
    ap.add_argument("--digest-date", default="", help="override digest date YYYY-MM-DD (tests/catchup only)")
    args = ap.parse_args()
    load_env_file()
    STATE.mkdir(parents=True, exist_ok=True); OUT.mkdir(parents=True, exist_ok=True)
    lock_fh = try_acquire_lock()
    if lock_fh is None:
        log("run_skipped_lock_held")
        print("previous run still active; skipping", file=sys.stderr)
        return 0
    run_id = None
    try:
        cfg = json.loads((BASE / "sources.json").read_text(encoding="utf-8"))
        now = datetime.now(timezone.utc)
        local = local_now(now)
        today = args.digest_date or DIGEST_DATE_OVERRIDE or local.strftime("%Y-%m-%d")
        trigger = TRIGGER_OVERRIDE or ("catchup" if args.catchup_check else "scheduled" if args.send else "manual")
        is_send_run = (args.send or os.environ.get("DIGEST_SEND") == "1") and not args.dry_run
        if args.catchup_check and not args.dry_run:
            # Decide from DB only: already delivered today -> do nothing (no dup).
            if db_delivered(today):
                rec = {"ts": now.isoformat(), "event": "catchup_noop_already_delivered", "digest_date": today}
                print(json.dumps(rec)); log("catchup_noop_already_delivered", digest_date=today)
                return 0
            # Past 09:30 today? If before 09:30 the regular schedule still owns today.
            sched = local.replace(hour=9, minute=30, second=0, microsecond=0)
            if local < sched and not args.digest_date:
                log("catchup_noop_before_schedule", digest_date=today)
                return 0
            trigger = "catchup"
            is_send_run = True  # catch-up means: run the normal pipeline and send
        if is_send_run and db_delivered(today):
            log("digest_skip_already_delivered", digest_date=today)
            print(f"digest for {today} already delivered; skipping duplicate", file=sys.stderr)
            return 0
        if is_send_run:
            run_id = db_start_run(today, (now - timedelta(hours=WINDOW_H)).isoformat(), now.isoformat(), trigger)
        cutoff = now - timedelta(hours=WINDOW_H)
        seen = load_seen()
        try:  # keep JSON dedupe store in sync with the authoritative DB mirror
            _con = db_connect()
            for _id, _url in _con.execute("SELECT item_id, url FROM seen_items"):
                seen.setdefault(_id, {"url": _url})
            _con.close()
        except Exception:
            pass
        fresh = collect(cfg, cutoff)
        # Inclusion gate: score every fresh item, keep only those passing the
        # inclusion test; log rejects so coverage gaps stay visible. Cap keeps
        # the digest short (fewer beats padded) — no minimum-count padding.
        scored, rejected = [], {}
        for it in fresh:
            keep, reason = passes_inclusion(it)
            if keep:
                scored.append(it)
            else:
                rejected[reason] = rejected.get(reason, 0) + 1
        log("inclusion_gate", kept=len(scored), rejected=rejected)
        items = dedupe(scored, seen)[:MAX_ITEMS]
        # Business signal: at most ONE item, only if it passed inclusion AND
        # carries a business signal alongside a concrete dev deliverable.
        # Renderers currently have no business section, so such an item is
        # kept out of main cards and logged instead of inventing a new section.
        main_items, biz = [], []
        for it in items:
            sig = it.get("_signals") or {}
            if sig.get("business") and it.get("source_type") not in ("official", "research") \
               and not sig.get("github_release"):
                biz.append(it)
            else:
                main_items.append(it)
        if biz:
            log("business_signal_suppressed_from_main", count=len(biz),
                titles=[b.get("title", "")[:80] for b in biz[:3]])
        items = main_items
        for it in items:
            it["label"] = classify(it["title"], it.get("source_type", ""), it.get("_signals"))
        body = format_digest(items, now)
        html_body = format_digest_html(items, now, f"{(now - timedelta(hours=WINDOW_H)).strftime('%d %b %Y %H:%M UTC')} to {now.strftime('%d %b %Y %H:%M UTC')}")
        subj = subject_line(items, now)
        stamp = now.strftime("%Y%m%dT%H%M%SZ")
        (OUT / f"digest-{stamp}.txt").write_text(body, encoding="utf-8")
        (OUT / f"digest-{stamp}.html").write_text(html_body, encoding="utf-8")
        print(body)
        should_send = is_send_run
        delivery = "not_attempted"
        error_category = None
        if should_send:
            try:
                sent = send_email(subj, body, html_body)
            except UncertainDelivery:
                sent = False
                delivery = "uncertain"
                error_category = "uncertain_delivery"
                log("delivery_uncertain", digest_date=today, run_id=run_id)
            if sent:
                delivery = "accepted"
                for it in items:
                    seen[it["id"]] = {"url": it["url"], "ts": now.isoformat()}
                save_seen(seen)
                db_mark_seen([(it["id"], it["url"]) for it in items], today)
            elif delivery != "uncertain":
                delivery = "rejected"
                error_category = "delivery_failed"
        if run_id:
            db_finish_run(run_id, "succeeded" if delivery == "accepted" else ("uncertain" if delivery == "uncertain" else "failed"),
                          email_status=delivery if delivery != "not_attempted" else None,
                          error_category=error_category, items_emailed=len(items) if delivery == "accepted" else 0)
        (STATE / "last_run.json").write_text(
            json.dumps({"ts": now.isoformat(), "items": len(items), "dry_run": args.dry_run,
                        "digest_date": today, "trigger": trigger, "delivery": delivery, "run_id": run_id}, indent=1),
            encoding="utf-8")
        log("run_ok" if delivery in ("accepted", "not_attempted") else "run_failed",
            items=len(items), dry_run=args.dry_run, digest_date=today, trigger=trigger,
            delivery=delivery, run_id=run_id)
        return 0 if delivery in ("accepted", "not_attempted") else 2
    except Exception as e:
        if run_id:
            try:
                db_finish_run(run_id, "failed", email_status="not_attempted", error_category="collection_failed")
            except Exception:
                pass
        log("run_exception", error=str(e)[:300], run_id=run_id)
        raise
    finally:
        release_lock(lock_fh)

def catchup_reconcile(now_utc=None, digest_date_override=""):
    """Startup/resume hook logic (called by catchup.py).
    - Same-day (today past 09:30, not delivered): caller runs digest --catchup-check.
    - Later-date resume: record every skipped date between last delivered/known
      date and today (exclusive of today), send NOTHING stale; today's normal
      09:30 run covers the current 24h window.
    Returns dict describing the decision; performs no collection/sending itself
    except DB skipped-date bookkeeping."""
    now_utc = now_utc or datetime.now(timezone.utc)
    local = local_now(now_utc)
    today = digest_date_override or local.strftime("%Y-%m-%d")
    sched = local.replace(hour=9, minute=30, second=0, microsecond=0)
    con = db_connect()
    last_delivered = con.execute("SELECT MAX(digest_date) FROM runs WHERE email_status='accepted'").fetchone()[0]
    last_known = con.execute("SELECT MAX(digest_date) FROM runs").fetchone()[0]
    con.close()
    if db_delivered(today):
        return {"action": "noop", "reason": "already_delivered", "digest_date": today}
    if local < sched and not digest_date_override:
        return {"action": "noop", "reason": "before_0930", "digest_date": today}
    skipped = []
    anchor_s = last_delivered or last_known
    if anchor_s and anchor_s < today:
        try:
            d = datetime.strptime(anchor_s, "%Y-%m-%d").date() + timedelta(days=1)
            end = datetime.strptime(today, "%Y-%m-%d").date()
            while d < end:
                db_record_skipped(d.isoformat())
                skipped.append(d.isoformat())
                d += timedelta(days=1)
        except Exception:
            pass
    return {"action": "run_today", "digest_date": today, "skipped_dates": skipped,
            "trigger": "catchup"}

if __name__ == "__main__":
    raise SystemExit(main())
