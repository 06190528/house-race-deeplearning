"""liveOddsJraRawHtml(fetch_live_odds_jra.py の保存)を、keibaodds の時系列(data/keibaodds_timeseries.json)と同じ形に変換し、鮮度を検査する。
使い方: python functions/scrape/parse_live_odds_jra.py --date 20261226 [--root <liveOddsJraRawHtml>] [--out out.json]
出力: {race_id: 記録}。時点は取得枠ではなく「ページに表示されたオッズ時刻」。同じ表示時刻は1つにまとめる。build_extra_o.make() にそのまま渡せる。
鮮度の検査(毎回表示): 枠ごとの 取得時刻−表示時刻(分)、隣の枠と全頭同じ値のレースの割合、表示時刻を読めなかった件数。
"""
import argparse, collections, glob, html, json, os, re, statistics, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from parse_keibaodds_timeseries import FINAL_LABEL, hm_to_min, parse_race
TRACK = dict(zip("01 02 03 04 05 06 07 08 09 10".split(), "札幌 函館 福島 新潟 東京 中山 中京 京都 阪神 小倉".split()))


def f(x):
    try: v = float(x.replace(",", ""))
    except (ValueError, AttributeError): return None
    return v if v > 0 else None


def label(shown):
    """表示(例: 最終オッズ、9時45分現在、9:45現在) → 'HH:MM' か 最終オッズ か None"""
    if not shown: return None
    if "最終" in shown: return FINAL_LABEL
    m = re.search(r"(\d{1,2})[時:：](\d{1,2})", shown); return f"{int(m[1]):02d}:{int(m[2]):02d}" if m else None


def rows(p):
    """{馬番: (単勝, 複勝下限)}。取消などは None。"""
    out = {}
    for tr in re.findall(r"<tr\b.*?</tr>", p, flags=re.S):
        n = re.search(r'<td class="num">\s*(\d+)\s*</td>', tr); t = re.search(r'<td class="odds_tan">(.*?)</td>', tr, flags=re.S)
        if not n or not t: continue
        u = re.search(r'<span class="min">\s*([\d.,]+)', tr); out[n[1]] = (f(html.unescape(re.sub(r"<[^>]+>", "", t[1])).strip()), f(u[1]) if u else None)
    return out


def load(root, date):
    d = os.path.join(root, date); snaps = collections.defaultdict(list)
    for l in open(os.path.join(d, "_index.jsonl"), encoding="utf-8"):
        x = json.loads(l); q = os.path.join(d, f"{x['race_id']}_s{x['slot']:02d}.html")
        if os.path.exists(q): x["rows"] = rows(open(q, encoding="utf-8").read()); x["label"] = label(x["shown"]); snaps[x["race_id"]].append(x)
    return snaps


def convert(snaps, date):
    out = {}; why = collections.Counter()
    for rid, s in snaps.items():
        s = sorted((x for x in s if x["label"] and x["rows"]), key=lambda x: x["fetched_at"]); u = {x["label"]: x for x in s}   # 同じ時点は後の取得
        s = sorted(u.values(), key=lambda x: (x["label"] == FINAL_LABEL, hm_to_min(x["label"]) or 0), reverse=True)   # 新しい順
        if not s: why["no_label"] += 1; continue
        last = max(s, key=lambda x: x["fetched_at"]); nums = sorted({k for x in s for k in x["rows"]}, key=int); lab = [x["label"] for x in s]
        race = {"race_info": {"race_time": last["post"] or "", "track": TRACK.get(rid[4:6]), "race": int(rid[10:])}, "link_info": {"netkeiba": rid},
                "odds_info": {"time_odds_times": {"tanpuku": lab, "huku": lab}},
                "horse_info": {k: {"time_min_odds": {"tanpuku": [x["rows"].get(k, (None,) * 2)[0] for x in s], "huku": [x["rows"].get(k, (None,) * 2)[1] for x in s]}} for k in nums}}
        r, w = parse_race(race, f"{date[:4]}-{date[4:6]}-{date[6:]}"); why[w] += 1
        if r: out[r[0]] = r[1]
    return out, why


def report(snaps):
    lag = collections.defaultdict(list); same = collections.Counter(); n = collections.Counter(); bad = sum(x["label"] is None for s in snaps.values() for x in s)
    for s in snaps.values():
        s = sorted(s, key=lambda x: x["fetched_at"])
        for x in s:
            m = hm_to_min(x["label"]) if x["label"] else None
            if m is not None: lag[x["slot"]].append(int(x["fetched_at"][11:13]) * 60 + int(x["fetched_at"][14:16]) - m)
        for a, b in zip(s, s[1:]): k = (a["slot"], b["slot"]); n[k] += 1; same[k] += a["rows"] == b["rows"]
    print("レース", len(snaps), "取得", sum(map(len, snaps.values())), "表示時刻を読めない", bad)
    for k in sorted(lag, reverse=True): print(f"  枠{k:2d}: {len(lag[k])}件 取得−表示(分) 中央{statistics.median(lag[k])} 最大{max(lag[k])}")
    for k in sorted(n, reverse=True): print(f"  枠{k[0]}→{k[1]}: 全頭同じ値 {same[k]}/{n[k]}")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--date", required=True); ap.add_argument("--root", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "liveOddsJraRawHtml")); ap.add_argument("--out")
    a = ap.parse_args(); s = load(a.root, a.date); report(s); o, why = convert(s, a.date); print("変換", len(o), dict(why))
    if a.out: json.dump(o, open(a.out, "w", encoding="utf-8"), ensure_ascii=False)


if __name__ == "__main__":
    main()
