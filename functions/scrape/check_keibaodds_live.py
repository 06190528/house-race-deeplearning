"""発走前に保存した keibaodds の値(keibaoddsLiveData)と、後で取り直した同じレースの時系列が、同じ時刻ラベルで一致するかを調べる。
使い方(Windows): python check_keibaodds_live.py <YYYYMMDD>   その日の全ページを1回だけ読む(2秒間隔)。標準ライブラリだけ。"""
import glob, gzip, json, os, sys, time
import capture_keibaodds_nar as C

date = sys.argv[1]
saved = {}
for f in sorted(glob.glob(os.path.join(C.OUT, date, "*_k*.json.gz"))):
    if "_ktest" not in f:
        j = json.load(gzip.open(f, "rt", encoding="utf-8")); saved.setdefault(j["meta"]["race_id"], []).append(j)
later, page = {}, 0
while page < 40:
    page += 1
    ri = ((C.get(date, page).get("nar_info") or {}).get("race_info")) or []
    if not ri:
        break
    for r in ri:
        later[r["link_info"]["netkeiba"]] = r
    time.sleep(2)


def series(race, key):
    """{(券種, 馬番, 時刻ラベル): 値}"""
    tl = race["odds_info"].get("time_odds_times") or {}
    out = {}
    for hn, h in race["horse_info"].items():
        for t, s in (h.get(key) or {}).items():
            labs = tl.get(t) or []
            if isinstance(s, list) and len(s) == len(labs):
                for l, v in zip(labs, s):
                    if "最終" not in l:
                        out[(t, hn, l.strip())] = v
    return out


for key in ("time_vote_rates", "time_min_odds"):
    tot = {}; done = races = 0; lost = 0
    for rid, snaps in saved.items():
        r = later.get(rid)
        if r is None or "最終" not in (((r["odds_info"].get("time_odds_times") or {}).get("tanpuku") or [""])[0]):
            continue
        races += 1
        b = series(r, key)
        for j in snaps:
            for k, v in series(j["race"], key).items():
                if k not in b:
                    lost += 1; continue
                c = tot.setdefault(k[0], [0, 0, 0.0]); c[0] += 1; c[1] += v == b[k]
                try:
                    c[2] = max(c[2], abs(float(v) - float(b[k])))
                except (TypeError, ValueError):
                    pass
    print(f"== {key} 確定したレース{races} / 保存があるレース{len(saved)} 後の版に無いラベル{lost}")
    for t, (n, same, mx) in tot.items():
        print(f"  {t:8s} 比較{n:6d} 一致{same / n:7.2%} 最大差{mx:g}")
