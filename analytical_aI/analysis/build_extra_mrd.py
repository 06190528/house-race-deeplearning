"""束MRの診断用の1列: 前走(NAR)の log(1/確定オッズ) のレース内平均との差。登録 memos/prereg_mr_hh_20261224.md の「診断」。
使い方(Windows): python -m analytical_aI.analysis.build_extra_mrd  → data/cache/extra_MRD.pkl(列 mrd_prev)
"""
import os
import numpy as np
from analytical_aI.analysis import build_extra_mrhh as B

if __name__ == "__main__":
    d = B.load(); y = B.dm(-np.log(d["odds_final"].where(d["odds_final"] > 0).values), d["race_id"].values)
    d["mrd_prev"] = d.assign(y=y).groupby(d["horse_id"].astype(str))["y"].shift(1)      # 日付順・同じ日に2回走る行は無い(loadで確認)
    d[B.KEY + ["mrd_prev"]].to_pickle(os.path.join(B.C, "extra_MRD.pkl")); print(d.shape, "被覆", round(d["mrd_prev"].notna().mean(), 3))
