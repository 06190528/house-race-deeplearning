"""「古い列」(前処理にあって基準に無い列)の先読み検査。NARのみ、約5分。ファイルは保存しない。
使い方: python -W ignore -m analytical_aI.analysis.check_leak_old [--start 20241101] [--day 20250515] [--later 20250901]
検査1: その日の出走馬の結果(着順・タイム・上がり・通過順・賞金・オッズ・人気・着差)をレース内で入れ替え、当日の列が変わるか
検査2: その日より後のデータを足して、当日以前の列が変わるか
"""
import argparse, json, os
import pandas as pd
from analytical_aI.analysis import check_leak_all as L, check_leak_dnf as D
from analytical_aI.analysis.build_bundle_extras import DROP
from analytical_aI.analysis.eval_nar_extra import B1
from analytical_aI.data.keep_dnf import keep_dnf
from analytical_aI.data.preprocessor import FEATURE_COLS, preprocess_data


def run(start, end, day):
    dt = json.load(open(os.path.join(L.root, "data/race_dates.json")))
    rs = sorted(r for r in (f[:-5] for f in os.listdir(L.D) if f.endswith(".json")) if int(r[4:6]) > 10 and r[4:6] != "65" and start <= str(dt.get(r, "0")) <= end)
    return preprocess_data(keep_dnf([y for r in rs for y in D.rows(r, str(dt[r]) == day)])[0])[0]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--start", default="20241101"); ap.add_argument("--day", default="20250515"); ap.add_argument("--later", default="20250901"); a = ap.parse_args()
    b = run(a.start, a.day, ""); s = run(a.start, a.day, a.day); l = run(a.start, a.later, "")
    F = [c for c in b.columns if c not in set(FEATURE_COLS) | set(B1) | DROP and c != "horse_number"]
    t = pd.Timestamp(a.day); x, y = b[b.date == t], s[s.date == t]
    w = x.merge(y, on=L.K, suffixes=("", "_y")); assert (w["rank"] != w["rank_y"]).mean() > 0.5, "入れ替えが効いていない"
    L.cmp(x, y, F, "検査1 当日の結果の入れ替え:"); L.cmp(b, l[l.date <= t], F, "検査2 先のデータの追加:")


if __name__ == "__main__":
    main()
