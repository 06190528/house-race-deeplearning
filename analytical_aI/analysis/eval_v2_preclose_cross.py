"""他券種の歪み(lr_*)が、「買える時点(発走1〜2分前=最後のclock)」のオッズを土台にしても効くかの検定(課題1の実運用版)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.eval_v2_preclose_cross [--seeds 5 --workers 4] [--walk]
  eval_v2_preclose.py の build/fit_predict/summarize を再利用(そのファイルは変更しない)。
  P0 = T-0土台 resid(従来の特徴量)、P1 = P0 + lr_huku/umaren/wide/umatan/trio(data/cache/extra_cross.pkl)。
  同じJRAレース集合・同じseed。主指標: P1−P0 の「対 確定オッズ市場」LL差(買える情報で確定市場にどれだけ近づくか)。
  JRAのみ・学習<2025-10-19・テスト>=2025-10-19(--walk で4窓)。ROIはT-0で賭けて確定オッズで払戻(参考)。
"""
import argparse, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P

CROSS = ["lr_huku", "lr_umaren", "lr_wide", "lr_umatan", "lr_trio"]


def diff_ci(a, b, rng):
    """a,b: fit_predictの出力(同じレース順)。勝ち馬行でのlog pm の差(b-a)と、対確定市場の差。"""
    wa = a[a.win].drop_duplicates("race_id").set_index("race_id"); wb = b[b.win].drop_duplicates("race_id").set_index("race_id")
    idx = wa.index.intersection(wb.index)
    wa, wb = wa.loc[idx], wb.loc[idx]
    d = np.log(wb.pm.values) - np.log(wa.pm.values)
    bm = E._boot_means(d, rng)
    return d.mean(), np.quantile(bm, .005), np.quantile(bm, .995), len(idx), np.log(wb.pm.values) - np.log(wb.pk_final.values)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--walk", action="store_true"); a = ap.parse_args()
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = P.build(df, 0, False)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_cross.pkl")); ex["horse_number"] = ex["horse_number"].astype(int)
    d["horse_number"] = d["horse_number"].astype(int)
    n0 = len(d)
    d = d.merge(ex, on=["race_id", "horse_number"], how="left"); assert len(d) == n0
    d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    f0 = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]
    f1 = f0 + CROSS
    print(f"JRA T-0あり: {d.race_id.nunique()}レース 特徴量 P0={len(f0)} P1={len(f1)} lr_umaren非欠損率={d['lr_umaren'].notna().mean():.3f}", flush=True)
    seeds = [100 + i for i in range(a.seeds)]; rng = np.random.default_rng(11)
    wins = [("2025-10-19", "2100-01-01")] if not a.walk else [("2024-05-01", "2024-11-01"), ("2024-11-01", "2025-05-14"), ("2025-05-14", "2025-10-19"), ("2025-10-19", "2100-01-01")]
    for s0, e0 in wins:
        tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        print(f"--- 窓 {s0}〜{e0} 学習{tr.race_id.nunique()} テスト{te.race_id.nunique()}", flush=True)
        r0 = P.fit_predict(tr, te, f0, seeds, a.workers, "odds_pre")
        r1 = P.fit_predict(tr, te, f1, seeds, a.workers, "odds_pre")
        P.summarize("P0: T-0土台(他券種なし)", r0, rng); P.summarize("P1: T-0土台+他券種lr", r1, rng)
        m, lo, hi, n, _ = diff_ci(r0, r1, rng)
        w0 = r0[r0.win].drop_duplicates("race_id"); w1 = r1[r1.win].drop_duplicates("race_id")
        c0 = (np.log(w0.pm) - np.log(w0.pk_final)).mean(); c1 = (np.log(w1.pm) - np.log(w1.pk_final)).mean()
        print(f"  ★P1−P0 (対自分の土台で比べたモデル尤度の差): {m:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] n={n} / 対確定市場: P0 {c0:+.5f} → P1 {c1:+.5f} (差 {c1-c0:+.5f})", flush=True)


if __name__ == "__main__":
    main()
