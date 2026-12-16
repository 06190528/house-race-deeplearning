"""diag_thin_market_nar の窓別再現(prereg_thin.md の追記どおり)。a=0.3、競馬場群(南関東/その他)ごと、4窓別。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_thin_market_windows [--run nar_O_s100] [--which cand]
再現基準: 「その他」が4窓中3窓以上で正 かつ (その他−南関東) が4窓中3窓以上で正。
"""
import argparse, os
import numpy as np, pandas as pd
from analytical_aI.analysis.diag_thin_market_nar import root, race_gain, A_MAIN


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--run", default="nar_O_s100"); ap.add_argument("--which", default="cand"); a = ap.parse_args()
    ok1 = ok2 = 0; rng = np.random.default_rng(7)
    for i in range(4):
        d = pd.read_pickle(os.path.join(root, "runs", a.run, f"{a.which}_w{i}.pkl")).reset_index(drop=True)
        rid = d.race_id.astype(str); d["grp"] = np.where(rid.str[4:6].isin(["42", "43", "44", "45"]), "南関東", "その他")
        for c in ("pm", "pk_final"): d[c] = d[c] / d.groupby("race_id")[c].transform("sum")
        g = {k: race_gain(d[d.grp == k], A_MAIN).values for k in ("その他", "南関東")}
        bs = {k: np.array([v[rng.integers(0, len(v), len(v))].mean() for _ in range(1000)]) for k, v in g.items()}
        diff = bs["その他"] - bs["南関東"]
        m = {k: v.mean() for k, v in g.items()}; ok1 += m["その他"] > 0; ok2 += (m["その他"] - m["南関東"]) > 0
        print(f"窓{i} {d.date.min().date()}〜{d.date.max().date()}  その他 n={len(g['その他'])} {m['その他']:+.5f}  南関東 n={len(g['南関東'])} {m['南関東']:+.5f}  差 {m['その他'] - m['南関東']:+.5f} 95%CI[{np.quantile(diff, .025):+.5f},{np.quantile(diff, .975):+.5f}]")
    print(f"その他が正の窓: {ok1}/4、差が正の窓: {ok2}/4 -> 再現(窓別) {'成立' if ok1 >= 3 and ok2 >= 3 else '不成立'}")


if __name__ == "__main__":
    main()
