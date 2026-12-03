#!/usr/bin/env python3
"""
liveOddsRawData/<日付>/<race_id>_m<offset>.json(fetch_live_odds.py の生データ)を、馬ごとの行にパースする(Stage2)。

使い方:
  python3 parse_live_odds.py                       # 全日付をパースして data/live_odds_rows.json に出力
  python3 parse_live_odds.py --date 20261203       # 1日だけ(標準出力に件数。--out を付ければ保存)
  python3 parse_live_odds.py --report              # 完全性レポート(保存率・取得の遅れ・失敗数)も表示
  オプション: --out data/live_odds_rows.json(既定) / --no-write(出力ファイルを作らない)

出力(list of dict、1行=1レース×1時点×1頭):
  race_id, date, kind(nar|jra), slot(30/10/5/2), fetched_at, minutes_before_actual,
  horse_num(馬番), waku(枠。NARのみ), horse_id(netkeiba馬ID。NARのみ), name(NARのみ),
  ninki(人気), win(単勝), place_lo / place_hi(複勝の下限/上限)。取消などで値が無ければ null。
  ※NARのHTMLには連系の表(馬連・馬単・3連複・3連単)も入っているが、ここでは単勝・複勝だけ取る。
    必要になったら生データから別途パースできる(生HTMLを保存しているため)。

完全性レポートの「期待数」= 日程(_schedule_<kind>.json)のレース数 × 4 offset。
"""

import argparse
import glob
import json
import os
import re
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))
RAW_ROOT = os.path.join(HERE, "liveOddsRawData")
DEFAULT_OUT = os.path.join(HERE, "..", "..", "data", "live_odds_rows.json")


def _f(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v > 0 else None


def parse_nar(html):
    """最初の単勝・複勝の表だけを見る(後続の表は別券種)。"""
    start = html.find('<div class="RaceOdds_HorseList Tanfuku">')
    if start < 0:
        return []
    end = html.find('<div class="RaceOdds_HorseList', start + 10)
    block = html[start:end if end > 0 else len(html)]
    rows = []
    for tr in re.findall(r"<tr>(.*?)</tr>", block, flags=re.S):
        num = re.search(r'<td class="Waku">(\d+)</td>', tr)
        if not num:
            continue
        waku = re.search(r'<td class="Waku\d*">(\d+)</td>', tr)
        ninki = re.search(r'<td class="Ninki">(\d+)</td>', tr)
        name = re.search(r'<td class="Horse_Name"><a[^>]*>([^<]*)</a>', tr)
        hid = re.search(r"umalink_(\d+)", tr)
        odds = re.findall(r'<td class="Odds"><span class="Odds ?">([^<]*)</span></td>', tr)
        win = _f(odds[0]) if odds else None
        pl = re.findall(r"[\d.]+", odds[1]) if len(odds) > 1 else []
        rows.append({
            "horse_num": int(num.group(1)),
            "waku": int(waku.group(1)) if waku else None,
            "horse_id": hid.group(1) if hid else None,
            "name": name.group(1).strip() if name else None,
            "ninki": int(ninki.group(1)) if ninki else None,
            "win": win,
            "place_lo": _f(pl[0]) if pl else None,
            "place_hi": _f(pl[1]) if len(pl) > 1 else None,
        })
    return rows


def parse_jra(body):
    try:
        odds = (json.loads(body).get("data") or {}).get("odds") or {}
    except ValueError:
        return []
    win, place = odds.get("1") or {}, odds.get("2") or {}
    rows = []
    for num in sorted(set(win) | set(place), key=int):
        w = win.get(num) or []
        p = place.get(num) or []
        rows.append({
            "horse_num": int(num), "waku": None, "horse_id": None, "name": None,
            "ninki": int(w[2]) if len(w) > 2 and str(w[2]).isdigit() else None,
            "win": _f(w[0]) if w else None,
            "place_lo": _f(p[0]) if p else None,
            "place_hi": _f(p[1]) if len(p) > 1 else None,
        })
    return rows


def parse_day(day_dir):
    out, metas = [], []
    for path in sorted(glob.glob(os.path.join(day_dir, "*_m*.json"))):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
        except (OSError, ValueError):
            print(f"  壊れたファイルを飛ばす: {path}")  # 電源断などで空/途中のファイル
            continue
        meta = d["meta"]
        metas.append(meta)
        rows = parse_nar(d["body"]) if meta["kind"] == "nar" else parse_jra(d["body"])
        for r in rows:
            out.append({
                "race_id": meta["race_id"], "date": meta["date"], "kind": meta["kind"],
                "slot": meta["slot_min_before"], "fetched_at": meta["fetched_at"],
                "minutes_before_actual": meta["minutes_before_actual"], **r,
            })
    return out, metas


def report(day_dir, metas):
    date = os.path.basename(day_dir)
    for kind in ("nar", "jra"):
        sp = os.path.join(day_dir, f"_schedule_{kind}.json")
        if not os.path.exists(sp):
            continue
        n_races = len(json.load(open(sp, encoding="utf-8"))["races"])
        ms = [m for m in metas if m["kind"] == kind]
        if not n_races and not ms:
            continue
        late = [m["minutes_before_actual"] - m["slot_min_before"] for m in ms]  # 負=目標より遅れて取得
        fails = 0
        fp = os.path.join(day_dir, "_fail.jsonl")
        if os.path.exists(fp):
            fails = sum(1 for _ in open(fp, encoding="utf-8"))
        mism = sum(1 for m in ms if m.get("post_time_mismatch"))
        exp = n_races * 4
        extra = f", 目標との差 中央値{statistics.median(late):+.1f}分/最悪{min(late):+.1f}分" if late else ""
        print(f"[{date} {kind}] レース{n_races} 保存{len(ms)}/{exp}({(len(ms) / exp * 100 if exp else 0):.0f}%)"
              f"{extra}, 失敗記録{fails}件, 発走時刻不一致{mism}件")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date")
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--no-write", action="store_true")
    ap.add_argument("--report", action="store_true")
    args = ap.parse_args()
    days = [os.path.join(RAW_ROOT, args.date)] if args.date else sorted(glob.glob(os.path.join(RAW_ROOT, "2*")))
    rows = []
    for d in days:
        r, metas = parse_day(d)
        rows.extend(r)
        if args.report:
            report(d, metas)
    print(f"{len(days)}日, {len(rows)}行, {len({(r['race_id'], r['slot']) for r in rows})}レース×時点")
    if not args.no_write and (args.date is None or args.out != DEFAULT_OUT):
        os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(rows, f, ensure_ascii=False)
        print(f"出力: {args.out}")


if __name__ == "__main__":
    main()
