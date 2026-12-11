#!/usr/bin/env python3
"""
Build complete_dataset.csv: every jackpot match with the best odds available.

  * megajackpot.csv    all 3,502 matches and results
  * jackpot_odds.csv   odds recovered from football-data.co.uk
  * gh_results.csv     Forebet data collected by gh_forebet.py (optional)

Extra Forebet result files in the same layout can be added with --forebet.
Odds come from football-data where it has them, otherwise from Forebet.
"""
import argparse
import re
import sys
from pathlib import Path

import pandas as pd

KEY = ["draw_no", "event_no"]


def read(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--matches", default="megajackpot.csv")
    ap.add_argument("--fd", default="jackpot_odds.csv")
    ap.add_argument("--forebet", nargs="*", default=["gh_results.csv"])
    ap.add_argument("--out", default="complete_dataset.csv")
    args = ap.parse_args(argv)

    base = read(args.matches)[KEY + ["kickoff", "home", "away", "score", "result"]]
    base["postponed"] = ~base["score"].str.fullmatch(r"\d+:\d+")

    if Path(args.fd).exists():
        fd = read(args.fd)[KEY + ["fd_league", "odds_1", "odds_x", "odds_2", "odds_source"]]
        base = base.merge(fd.drop_duplicates(KEY), on=KEY, how="left")
    else:
        for c in ("fd_league", "odds_1", "odds_x", "odds_2", "odds_source"):
            base[c] = ""

    frames = []
    for p in args.forebet:
        if Path(p).exists():
            d = read(p)
            if {"status", "p1", "o1", "pick"}.issubset(d.columns):
                frames.append(d)
    cols = ["status", "pick", "p1", "px", "p2", "pred_score", "o1", "ox", "o2", "fb_path"]
    if frames:
        fb = pd.concat(frames, ignore_index=True)
        fb["_rank"] = (fb["status"] != "ok").astype(int)          # prefer ok rows
        fb = fb.sort_values("_rank").drop_duplicates(KEY)[KEY + cols]
        fb = fb.rename(columns={c: "fb_" + c if not c.startswith("fb_") else c for c in cols})
        base = base.merge(fb, on=KEY, how="left")
    else:
        for c in cols:
            base["fb_" + c if not c.startswith("fb_") else c] = ""
    base = base.fillna("")

    has_fd = base["odds_1"].str.len() > 0
    has_fb = base["fb_o1"].str.len() > 0
    base["odds_origin"] = ""
    base.loc[has_fd, "odds_origin"] = "football-data " + base.loc[has_fd, "odds_source"]
    use_fb = ~has_fd & has_fb
    base.loc[use_fb, "odds_origin"] = "forebet"
    for new, old in (("odds_1", "fb_o1"), ("odds_x", "fb_ox"), ("odds_2", "fb_o2")):
        base.loc[use_fb, new] = base.loc[use_fb, old]

    first = KEY + ["kickoff", "home", "away", "score", "result", "postponed",
                   "odds_1", "odds_x", "odds_2", "odds_origin", "fd_league"]
    rest = [c for c in base.columns if c not in first and c != "odds_source"]
    base[first + rest].to_csv(args.out, index=False)

    n = len(base)
    print(f"{args.out}: {n} matches")
    print(f"  odds from football-data : {int((has_fd).sum())}")
    print(f"  odds from Forebet only  : {int(use_fb.sum())}")
    print(f"  still without odds      : {int(((base['odds_1'] == '') & ~base['postponed']).sum())}"
          f"   (plus {int(base['postponed'].sum())} postponed)")
    print(f"  with Forebet pick/probs : {int((base['fb_p1'] != '').sum())}")


if __name__ == "__main__":
    sys.exit(main())
