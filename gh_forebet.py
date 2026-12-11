#!/usr/bin/env python3
"""
Forebet collector for GitHub Actions (also runs fine on a laptop).

Reads a list of jackpot matches (default: odds_unmatched.csv, the matches that
football-data.co.uk had no odds for) and, for each one, collects from Forebet:
probabilities (1/X/2), Forebet's pick, predicted score and the 1/X/2 odds.

How it finds a match: it searches for the team, opens the team's season page,
and accepts a game only if the DATE (+/- 1 day) and the FINAL SCORE both agree
with SportPesa's data, so wrong matches are rejected.

Built to keep going until it has the data:
  * RETRY QUEUE. If a match fails (page error, empty page), it is put back in the
    queue about 10 matches later and tried again, up to 4 times. The script
    never stops on one bad match.
  * RESUME. Every result is saved at once to gh_results.csv. Run it again and
    it skips everything already saved.
  * MEMORY. Team look-ups and the relevant season rows are remembered in
    gh_memo.json (small), so later runs don't repeat page loads.
  * BLOCKS. On a 403/429/Cloudflare page it waits 10, 20, 40, 60 minutes and
    restarts the browser. If it is still blocked it stops and says so.
  * It stops by itself after --hours (GitHub allows 6 hours per job).
  * It writes gh_status.json so the workflow knows whether to start another run.

Local use:
    pip install playwright beautifulsoup4 lxml
    playwright install chromium
    python gh_forebet.py --limit 5
"""

import argparse
import csv
import difflib
import json
import os
import random
import re
import shutil
import socket
import sys
import tempfile
import time
import traceback
import unicodedata
from collections import deque
from datetime import date, datetime, timedelta
from pathlib import Path

from bs4 import BeautifulSoup

BASE = "https://www.forebet.com"
OUT_FILE = Path("gh_results.csv")
MEMO_FILE = Path("gh_memo.json")
PROGRESS_FILE = Path("gh_progress.txt")
STATUS_FILE = Path("gh_status.json")
DONE_FILE = Path("DONE")

DELAY = (10.0, 20.0)                 # seconds between page loads (--delay changes it)
REST_EVERY = (25, 40)                # a longer rest after this many page loads
REST_SECONDS = (120, 240)
BACKOFF_MIN = [10, 20, 40, 60]       # minutes to wait after repeated blocks
RETRY_GAP = 10                       # a failed match comes back after about this many others
MAX_ATTEMPTS = 4                     # tries per match in one run
MAX_CONSECUTIVE_FAILS = 12           # this many failures in a row = stop (site down / blocked)

ALIASES = {
    "St. Truidense VV": "Sint-Truiden",
    "FC Salzburg": "Salzburg",
    "Olympique Lyon": "Lyon",
    "RC Celta de Vigo": "Celta Vigo",
}
FIELDS = [
    "draw_no", "event_no", "kickoff_date", "home", "away", "sp_hg", "sp_ag",
    "sp_result", "status", "team_slug", "fb_path", "fb_home", "fb_away",
    "fb_date", "p1", "px", "p2", "pick", "pred_score", "o1", "ox", "o2",
]
FINAL_STATUSES = {"ok", "not_found", "no_data"}
GENERIC = {"fc", "cf", "sc", "ac", "afc", "cd", "ud", "sd", "fk", "sk", "club",
           "de", "the", "calcio", "ssc", "as", "rc", "rcd", "us", "ca", "if", "il"}
DATE_RE = re.compile(r"(\d{2})/(\d{2})[\s/]*(\d{4})")


class Blocked(Exception):
    pass


class Transient(Exception):
    pass


class PageFailed(Exception):
    pass


class TimeUp(Exception):
    pass


class Abort(Exception):
    pass


def log(msg):
    print(f"{datetime.now():%H:%M:%S}  {msg}", flush=True)


def write_atomic(path, text):
    tmp = Path(str(path) + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def internet_up():
    for host in (("1.1.1.1", 443), ("8.8.8.8", 53)):
        try:
            socket.create_connection(host, timeout=5).close()
            return True
        except OSError:
            continue
    return False


def wait_for_internet(deadline):
    if internet_up():
        return
    start = time.time()
    log("Internet looks down. Waiting for it to come back...")
    while not internet_up():
        if time.time() > deadline:
            raise TimeUp()
        time.sleep(30)
    log(f"Internet is back after {(time.time() - start) / 60:.1f} min.")


# ----------------------------------------------------------------------------
# Browser
# ----------------------------------------------------------------------------
class Fetcher:
    def __init__(self, headless=False):
        self.headless = headless
        self.pw = self.ctx = self.page = self.profile = None
        self.live = 0
        self.next_rest = random.randint(*REST_EVERY)

    def start(self):
        from playwright.sync_api import sync_playwright
        self.pw = sync_playwright().start()
        self.profile = tempfile.mkdtemp(prefix="pw_")
        self.ctx = self.pw.chromium.launch_persistent_context(
            self.profile, headless=self.headless, locale="en-GB",
            viewport={"width": 1280, "height": 900})
        self.page = self.ctx.pages[0] if self.ctx.pages else self.ctx.new_page()

    def stop(self):
        for fn in (lambda: self.ctx and self.ctx.close(), lambda: self.pw and self.pw.stop()):
            try:
                fn()
            except Exception:
                pass
        if self.profile:
            shutil.rmtree(self.profile, ignore_errors=True)
        self.pw = self.ctx = self.page = self.profile = None

    def restart(self):
        self.stop()
        time.sleep(5)
        self.start()

    def get(self, path):
        if self.page is None:
            self.start()
        time.sleep(random.uniform(*DELAY))
        self.live += 1
        if self.live >= self.next_rest:
            rest = random.randint(*REST_SECONDS)
            log(f"resting {rest}s after {self.live} page loads")
            time.sleep(rest)
            self.live = 0
            self.next_rest = random.randint(*REST_EVERY)
        url = path if path.startswith("http") else BASE + path
        try:
            resp = self.page.goto(url, wait_until="domcontentloaded", timeout=60000)
            status = resp.status if resp else 0
            for _ in range(15):          # let a Cloudflare check clear by itself
                if "just a moment" in (self.page.title() or "").lower():
                    self.page.wait_for_timeout(2000)
                else:
                    break
            self.page.wait_for_timeout(1500)
            html = self.page.content()
        except Exception as e:
            raise Transient(str(e))
        low = html[:6000].lower()
        if (status in (403, 429, 503) or "just a moment" in low
                or "access denied" in low or "attention required" in low):
            raise Blocked(f"status {status}")
        if status == 404:
            return ""
        if status >= 400 or not html.strip():
            raise Transient(f"status {status}")
        return html


def safe_get(f, path, deadline):
    blocked = fails = 0
    while True:
        if time.time() > deadline:
            raise TimeUp()
        try:
            return f.get(path)
        except Blocked as e:
            if blocked >= len(BACKOFF_MIN):
                raise Abort("blocked")
            wait = BACKOFF_MIN[blocked] * 60
            blocked += 1
            if time.time() + wait > deadline:
                log(f"blocked ({e}); not enough time left to wait, stopping")
                raise Abort("blocked")
            log(f"BLOCKED ({e}). Waiting {wait // 60} min, then restarting the browser")
            time.sleep(wait)
            try:
                f.restart()
            except Exception as e2:
                log(f"browser restart problem: {e2}")
        except Transient as e:
            if not internet_up():
                wait_for_internet(deadline)
                try:
                    f.restart()
                except Exception as e2:
                    log(f"browser restart problem: {e2}")
                continue
            fails += 1
            if fails >= 3:
                raise PageFailed(f"{path}: {str(e)[:100]}")
            log(f"page problem ({str(e)[:80]}), trying again shortly")
            time.sleep(20 * fails)
            if fails >= 2:
                try:
                    f.restart()
                except Exception as e2:
                    log(f"browser restart problem: {e2}")


# ----------------------------------------------------------------------------
# Parsing
# ----------------------------------------------------------------------------
def norm(s):
    s = unicodedata.normalize("NFD", s or "")
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def core(s):
    toks = [t for t in norm(s).split() if t not in GENERIC]
    return " ".join(toks) or norm(s)


def similar(a, b):
    return difflib.SequenceMatcher(None, core(a), core(b)).ratio()


def strip_origin(h):
    return re.sub(r"^https?://[^/]+", "", h or "")


def parse_team_links(html):
    soup = BeautifulSoup(html, "lxml")
    best = {}
    for a in soup.select('a[href*="/teams/"]'):
        path = strip_origin(a.get("href"))
        if re.fullmatch(r"/en/teams/[^/]+", path):
            text = a.get_text(" ", strip=True)
            if path not in best or (text and not best[path]):
                best[path] = text
    return list(best.items())


def parse_rows(html):
    soup = BeautifulSoup(html, "lxml")
    rows = []
    for a in soup.select('a[href*="/matches/"]'):
        m = re.match(r"^\s*(\d+)\s*-\s*(\d+)", a.get_text())
        if not m:
            continue
        node = a
        for _ in range(6):
            node = node.parent
            if node is None:
                break
            hrefs = {x.get("href") for x in node.select('a[href*="/matches/"]')}
            if len(hrefs) > 1:
                break
            d = DATE_RE.search(node.get_text(" "))
            if d:
                try:
                    dt = date(int(d.group(3)), int(d.group(2)), int(d.group(1)))
                except ValueError:
                    break
                rows.append({"path": strip_origin(a.get("href")), "hg": int(m.group(1)),
                             "ag": int(m.group(2)), "date": dt})
                break
    return rows


def parse_match(html, path):
    mid = re.search(r"(\d+)$", path)
    if not mid:
        return None
    soup = BeautifulSoup(html, "lxml")
    for rc in soup.select("div.rcnt"):
        a = rc.select_one("a.tnmscn")
        if a and (a.get("href") or "").endswith(mid.group(1)):
            txt = lambda sel: [x.get_text(strip=True) for x in rc.select(sel)]
            probs = txt(".fprc span")[:3]
            pick = txt(".forepr")
            pred = txt(".ex_sc.tabonly") or txt(".ex_sc")
            odds = [o for o in txt(".haodd span")[:3] if re.fullmatch(r"\d+(\.\d+)?", o)]
            if len(probs) < 3 and len(odds) < 3:
                return None
            home = rc.select_one(".homeTeam")
            away = rc.select_one(".awayTeam")
            when = rc.select_one("time[datetime]")
            return {
                "fb_home": home.get_text(strip=True) if home else "",
                "fb_away": away.get_text(strip=True) if away else "",
                "fb_date": when.get("datetime") if when else "",
                "p": probs + [""] * (3 - len(probs)),
                "pick": pick[0] if pick else "",
                "pred": re.sub(r"\s+", "", pred[0]) if pred else "",
                "o": odds + [""] * (3 - len(odds)),
            }
    return None


# ----------------------------------------------------------------------------
# Memory of look-ups (small, saved between runs)
# ----------------------------------------------------------------------------
class Memo:
    def __init__(self, path, wanted_days):
        self.path = path
        self.data = {"search": {}, "season": {}}
        self.expanded = {d + timedelta(days=k) for d in wanted_days for k in (-1, 0, 1)}
        if path.exists():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and "search" in loaded and "season" in loaded:
                    self.data = loaded
            except (OSError, ValueError):
                log("memo file unreadable; starting a fresh one")

    def save(self):
        write_atomic(self.path, json.dumps(self.data, separators=(",", ":")))


def season_years(d):
    return [d.year + 1, d.year] if d.month >= 7 else [d.year]


def team_candidates(f, name, deadline, memo):
    if name in memo.data["search"]:
        return memo.data["search"][name]
    words = sorted(norm(name).split(), key=len, reverse=True)
    queries = []
    for q in [ALIASES.get(name), name, core(name), words[0] if words else None]:
        if q and len(q) > 2 and q not in queries:
            queries.append(q)
    found = []
    for q in queries:
        html = safe_get(f, "/en/search/" + q.replace(" ", "%20"), deadline)
        if html:
            links = parse_team_links(html)
            if links:
                target = ALIASES.get(name, name)
                scored = sorted(
                    links, reverse=True,
                    key=lambda x: max(similar(target, x[1]),
                                      similar(target, x[0].rsplit("/", 1)[-1].replace("-", " "))))
                found = [p for p, _ in scored[:4]]
                break
    memo.data["search"][name] = found
    return found


def season_rows(f, slug, yr, deadline, memo):
    key = f"{slug}/{yr}"
    if key in memo.data["season"]:
        return [{"path": p, "hg": g, "ag": a, "date": date.fromisoformat(d)}
                for p, g, a, d in memo.data["season"][key]]
    html = safe_get(f, key, deadline)
    rows = parse_rows(html) if html else []
    if html and not rows:
        return []              # looks like a bad page: don't remember it
    keep = [r for r in rows if r["date"] in memo.expanded]
    memo.data["season"][key] = [[r["path"], r["hg"], r["ag"], r["date"].isoformat()] for r in keep]
    return keep


def process(f, m, deadline, memo):
    out = {k: "" for k in FIELDS}
    out.update(draw_no=m["draw_no"], event_no=m["event_no"], kickoff_date=m["date"].isoformat(),
               home=m["home"], away=m["away"], sp_hg=m["hg"], sp_ag=m["ag"],
               sp_result=m["result"], status="not_found")
    for name in (m["home"], m["away"]):
        for slug in team_candidates(f, name, deadline, memo):
            for yr in season_years(m["date"]):
                hit = next((r for r in season_rows(f, slug, yr, deadline, memo)
                            if abs((r["date"] - m["date"]).days) <= 1
                            and r["hg"] == m["hg"] and r["ag"] == m["ag"]), None)
                if not hit:
                    continue
                out.update(team_slug=slug, fb_path=hit["path"], status="no_data")
                page = safe_get(f, hit["path"], deadline)
                info = parse_match(page, hit["path"]) if page else None
                if info:
                    out.update(status="ok", fb_home=info["fb_home"], fb_away=info["fb_away"],
                               fb_date=info["fb_date"], p1=info["p"][0], px=info["p"][1],
                               p2=info["p"][2], pick=info["pick"], pred_score=info["pred"],
                               o1=info["o"][0], ox=info["o"][1], o2=info["o"][2])
                return out
    return out


# ----------------------------------------------------------------------------
# Files
# ----------------------------------------------------------------------------
def load_matches(path):
    rows = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            sc = re.fullmatch(r"(\d+):(\d+)", (r.get("score") or "").strip())
            if not sc:
                continue                      # postponed / no real result
            rows.append({
                "draw_no": r["draw_no"], "event_no": r["event_no"],
                "date": datetime.strptime(r["kickoff"][:10], "%Y-%m-%d").date(),
                "home": r["home"], "away": r["away"],
                "hg": int(sc.group(1)), "ag": int(sc.group(2)), "result": r["result"],
            })
    rows.sort(key=lambda x: x["date"], reverse=True)
    return rows


def load_results():
    done = {}
    if not OUT_FILE.exists():
        return done
    good, bad = [], 0
    with OUT_FILE.open(newline="", encoding="utf-8", errors="replace") as fh:
        rd = csv.reader(fh)
        header = next(rd, None)
        for row in rd:
            if len(row) == len(FIELDS) and row[FIELDS.index("status")] in FINAL_STATUSES:
                good.append(row)
            elif row:
                bad += 1
    if header != FIELDS:
        shutil.move(str(OUT_FILE), str(OUT_FILE) + ".old")
        log("results file had another layout; moved to .old")
        return done
    if bad:
        with OUT_FILE.open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(FIELDS)
            w.writerows(good)
        log(f"repaired results file: dropped {bad} damaged line(s)")
    for row in good:
        done[(row[0], row[1])] = row[FIELDS.index("status")]
    return done


def write_status(total, counts, processed, gave_up, reason, started):
    done = sum(counts.values())
    remaining = total - done
    el = max(time.time() - started, 1)
    pace = processed / el * 3600
    cont = remaining > 0 and processed > 0 and reason in ("time", "finished")
    write_atomic(STATUS_FILE, json.dumps({
        "updated": datetime.now().isoformat(timespec="seconds"), "total": total, "done": done,
        "ok": counts.get("ok", 0), "not_found": counts.get("not_found", 0),
        "no_data": counts.get("no_data", 0), "remaining": remaining,
        "processed_this_run": processed, "gave_up_this_run": gave_up,
        "stopped_because": reason, "continue": cont}, indent=1))
    lines = (f"Updated {datetime.now():%Y-%m-%d %H:%M:%S}\n"
             f"Done {done} of {total} (ok {counts.get('ok', 0)}, not found "
             f"{counts.get('not_found', 0)}, no data {counts.get('no_data', 0)})\n"
             f"Remaining {remaining}. This run: {processed} matches (about {pace:.0f}/hour). "
             f"Stopped because: {reason}\n")
    write_atomic(PROGRESS_FILE, lines)
    if remaining == 0:
        DONE_FILE.write_text("all matches processed\n")
    return lines


def run(args, fetcher_cls=None):
    matches = load_matches(args.input)
    done = load_results()
    counts = {}
    for s in done.values():
        counts[s] = counts.get(s, 0) + 1
    if args.status:
        print(write_status(len(matches), counts, 0, 0, "status check", time.time()))
        return
    todo = [m for m in matches if (m["draw_no"], m["event_no"]) not in done]
    if args.limit:
        todo = todo[:args.limit]
    log(f"{len(matches)} matches in the list, {len(done)} already done, {len(todo)} to do this run")
    started = time.time()
    if not todo:
        write_status(len(matches), counts, 0, 0, "finished", started)
        log("Nothing left to do.")
        return

    memo = Memo(MEMO_FILE, {m["date"] for m in matches})
    deadline = float("inf") if args.hours <= 0 else started + args.hours * 3600
    f = (fetcher_cls or Fetcher)(headless=args.headless)
    queue = deque(todo)
    attempts, processed, gave_up, in_row = {}, 0, 0, 0
    reason = "finished"
    new_file = not OUT_FILE.exists()
    try:
        with OUT_FILE.open("a", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=FIELDS)
            if new_file:
                w.writeheader()
                fh.flush()
            while queue:
                if time.time() > deadline:
                    raise TimeUp()
                m = queue.popleft()
                key = (m["draw_no"], m["event_no"])
                res, why = None, None
                try:
                    res = process(f, m, deadline, memo)
                    if res["status"] == "no_data":
                        why = "match page had no data"
                except PageFailed as e:
                    why = str(e)
                if why:
                    n = attempts[key] = attempts.get(key, 0) + 1
                    in_row += 1
                    if n < MAX_ATTEMPTS:
                        pos = min(RETRY_GAP, len(queue))
                        queue.insert(pos, m)
                        log(f"RETRY LATER: {m['home']} v {m['away']} ({why[:60]}). "
                            f"Attempt {n}/{MAX_ATTEMPTS}, back after {pos} others")
                    elif res is not None:      # page exists but has no data: keep a note
                        why = None
                    else:
                        gave_up += 1
                        log(f"GAVE UP for this run: {m['home']} v {m['away']} (will retry next run)")
                    if in_row >= MAX_CONSECUTIVE_FAILS:
                        raise Abort("failing")
                    if why:
                        continue
                in_row = 0
                w.writerow(res)
                fh.flush()
                os.fsync(fh.fileno())
                memo.save()
                counts[res["status"]] = counts.get(res["status"], 0) + 1
                processed += 1
                write_status(len(matches), counts, processed, gave_up, "running", started)
                log(f"[{sum(counts.values())}/{len(matches)}] {m['date']} {m['home']} v {m['away']} "
                    f"-> {res['status']}  ({len(queue)} left in queue)")
    except TimeUp:
        reason = "time"
        log("Time limit reached. Stopping cleanly.")
    except Abort as e:
        reason = str(e)
        log(f"STOPPED: {e}. Progress is saved.")
    except KeyboardInterrupt:
        reason = "interrupted"
        log("Stopped by you. Progress is saved.")
    except Exception:
        reason = "error"
        log("UNEXPECTED ERROR (progress is saved):\n" + traceback.format_exc())
    finally:
        try:
            f.stop()
        except Exception:
            pass
        try:
            memo.save()
        except Exception:
            pass
        log(write_status(len(matches), counts, processed, gave_up, reason, started).strip())


def main(argv=None):
    global DELAY
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="odds_unmatched.csv")
    ap.add_argument("--hours", type=float, default=5.3, help="stop after this many hours (0 = no limit)")
    ap.add_argument("--limit", type=int, default=0, help="only do this many matches (testing)")
    ap.add_argument("--delay", type=float, nargs=2, metavar=("MIN", "MAX"), default=None,
                    help="seconds to wait between pages (default 10 20)")
    ap.add_argument("--headless", action="store_true",
                    help="hide the browser (more likely to be blocked; on GitHub use xvfb instead)")
    ap.add_argument("--status", action="store_true")
    args = ap.parse_args(argv)
    if args.delay:
        DELAY = (args.delay[0], max(args.delay))
    run(args)


if __name__ == "__main__":
    sys.exit(main())
