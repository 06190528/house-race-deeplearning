"""check_leak_old の補い: レース内の入れ替えでは見えない「当日のレース全体の値」の混入を調べる。NARのみ、約4分。
使い方: python -W ignore -m analytical_aI.analysis.check_leak_race
検査3: その日の全レースのタイム・上がり(1.1倍)・ラップ(1.1倍)・賞金(3倍)・通過順(逆順)を書き換え、当日の列が変わるか(賞金は発走前に決まるので、賞金だけで変わる列は別に確認する)
"""
import json, os
import pandas as pd
from analytical_aI.analysis import check_leak_all as L
from analytical_aI.analysis.build_bundle_extras import DROP, LEAK
from analytical_aI.analysis.eval_nar_extra import B1
from analytical_aI.data.keep_dnf import keep_dnf
from analytical_aI.data.preprocessor import FEATURE_COLS, preprocess_data

START, DAY = "20241101", "20250515"
mul = lambda v, k: v * k if isinstance(v, (int, float)) else v


def run(mode):
    dt = json.load(open(os.path.join(L.root, "data/race_dates.json")))
    rs = sorted(r for r in (f[:-5] for f in os.listdir(L.D) if f.endswith(".json")) if int(r[4:6]) > 10 and r[4:6] != "65" and START <= str(dt.get(r, "0")) <= DAY)
    raw = []
    for r in rs:
        h = L.rows(r, False)
        if str(dt[r]) == DAY:
            for q in h:
                if mode == "time":
                    q["time"] = mul(q.get("time"), 1.1); q["last_3f"] = mul(q.get("last_3f"), 1.1); q["race_first_3f"] = mul(q.get("race_first_3f"), 1.1); q["race_last_3f"] = mul(q.get("race_last_3f"), 1.1)
                    if q.get("corner_passing"): q["corner_passing"] = q["corner_passing"][::-1]
                if mode == "prize": q["prize"] = mul(q.get("prize"), 3)
        raw += h
    return preprocess_data(keep_dnf(raw)[0])[0]


def main():
    b = run("")
    F = [c for c in b.columns if c not in DROP | LEAK and c not in ("horse_number", "sire_bloodline", "maternal_sire_bloodline")]
    print("調べる列", len(F), "(基準の列も含む)", flush=True)
    t = pd.Timestamp(DAY)
    for mode, name in (("time", "検査3a タイム・上がり・ラップ・通過順の書き換え:"), ("prize", "検査3b 賞金の書き換え:")):
        x = run(mode); L.cmp(b[b.date == t], x[x.date == t], F, name)


if __name__ == "__main__":
    main()
