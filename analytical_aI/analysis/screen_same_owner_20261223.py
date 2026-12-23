"""NAR 同馬主の並走(同じ厩舎の2頭が同じレース)の検定。事前登録は memos/prereg_same_owner_20261223.md。
使い方(Mac。数分): python3 -m analytical_aI.analysis.screen_same_owner_20261223
入力: functions/scrape/raceData/*.json(確定オッズ・着順・trainer_id)。
出力: 標準出力のみ(ログは memos/logs/20261223_same_owner.md に手で書く)。
期間は 2023-11-01〜2025-10-18(選定用)。2025-10-19以降は読まない。
"""
import glob, json, math, os, random, statistics

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAW = os.path.join(ROOT, "functions", "scrape", "raceData")
LO, HI = "20231101", "20251018"
NANKAN_HYOGO = {"42", "43", "44", "45", "50", "51"}


def races():
    for p in glob.glob(os.path.join(RAW, "*.json")):
        rid = os.path.basename(p)[:-5]
        venue = rid[4:6]
        if venue == "65" or int(venue) < 30:  # NAR のみ
            continue
        d = rid[:4] + rid[6:10]
        if not (LO <= d <= HI):
            continue
        hs = json.load(open(p, encoding="utf-8")).get("horses", [])
        times = [h["time"] for h in hs if h.get("time")]
        if not times or min(times) > 160:  # 既存の one() と同じ条件
            continue
        if not hs or any(not h.get("odds") or not h.get("horse_id") for h in hs):
            continue
        yield rid, d, venue, hs


def main():
    pairs = []  # (d, p_mkt_x1, region, half)
    n_races = 0
    for rid, d, venue, hs in races():
        n_races += 1
        inv = {id(h): 1.0 / float(h["odds"]) for h in hs}
        tot = sum(inv.values())
        resid = {id(h): (1.0 if h.get("rank") == 1 else 0.0) - inv[id(h)] / tot for h in hs}
        pmk = {id(h): inv[id(h)] / tot for h in hs}
        groups = {}
        for h in hs:
            t = h.get("owner_id")
            if t:
                groups.setdefault(t, []).append(h)
        for g in groups.values():
            if len(g) != 2:
                continue
            a, b = g
            if a.get("trainer_id") == b.get("trainer_id"):  # 同厩の組は除く
                continue
            if float(a["odds"]) == float(b["odds"]):
                continue
            x1, x0 = (a, b) if float(a["odds"]) > float(b["odds"]) else (b, a)  # x1 = 人気の低い方
            dd = resid[id(x1)] - resid[id(x0)]
            region = "南関東兵庫" if venue in NANKAN_HYOGO else "その他"
            half = "前半" if d < "20241101" else "後半"
            pairs.append((dd, pmk[id(x1)], region, half, x1))
    print(f"NAR 選定用 レース数 {n_races}  同馬主2頭の組(厩舎違い) {len(pairs)}")

    def summary(name, rows):
        ds = [r[0] for r in rows]
        n = len(ds)
        if n < 2:
            print(name, "n<2"); return None
        m = statistics.mean(ds)
        sd = statistics.stdev(ds)
        se = sd / math.sqrt(n)
        print(f"{name}: n={n} d̄={m:+.5f} sd={sd:.4f} SE={se:.5f} "
              f"95%CI[{m-1.96*se:+.5f},{m+1.96*se:+.5f}] 99%CI[{m-2.576*se:+.5f},{m+2.576*se:+.5f}] "
              f"検出できる d̄≈{2.8*se:.5f}")
        return m, se

    main_res = summary("主検定(人気の低い方 − 高い方)", pairs)
    rng = random.Random(1)
    placebo = []
    for dd, pm, reg, half, x1 in pairs:
        placebo.append((-dd if rng.random() < 0.5 else dd, pm, reg, half, x1))
    summary("偽の列(seed=1で入れ替え)", placebo)
    print("-- 記述のみ --")
    for key, idx in [("前半/後半", 3), ("地域", 2)]:
        for v in sorted({r[idx] for r in pairs}):
            summary(f"  {key}={v}", [r for r in pairs if r[idx] == v])
    for lo, hi, lab in [(0, .03, "<3%"), (.03, .08, "3-8%"), (.08, .2, "8-20%"), (.2, 1.01, ">20%")]:
        summary(f"  p_mkt(x=1)={lab}", [r for r in pairs if lo <= r[1] < hi])
    if main_res:
        m, se = main_res
        lo99 = m - 2.576 * se
        print("判定(事前登録どおり):", "採用候補(99%下限>0)" if lo99 > 0 else "閉じる側(99%下限<=0)。ゼロを含むかを確認")


if __name__ == "__main__":
    main()
