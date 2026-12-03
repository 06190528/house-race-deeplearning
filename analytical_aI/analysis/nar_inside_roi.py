"""NARダート「内枠×直近7日の偏り(x_in_7d)」の単勝ROI検証(事前登録は memos/WORKLOG.md 20261201夜)。
使い方: .venv/bin/python3 -I -m analytical_aI.analysis.nar_inside_roi   (data/cache/track_bias_features.pkl が必要)
注意: oddsは確定オッズ(実運用では締切前の値しか取れない)。
"""
import numpy as np, pandas as pd
d = pd.read_pickle("data/cache/track_bias_features.pkl")
d = d[(d.league == "NAR") & (d.track_type == "ダ")].dropna(subset=["x_in_7d", "odds", "p_mkt"]).copy()
d["date"] = d["date"].astype(str)
d["ret"] = d["win"] * d["odds"]
tr, te = d[d.date <= '20211231'], d[d.date >= '20220101']
cut = tr["x_in_7d"].quantile(0.8)
band = lambda x: x[(x.p_mkt >= .03) & (x.p_mkt <= .20)]
print(f"学習N={len(tr)} 評価N={len(te)} 閾値(上位20%)={cut:.4f}")
rng = np.random.default_rng(0)
def boot(sub, ref, n=2000):
    """(日付×場)クラスタのブートストラップ。subとrefは同じ母集団のクラスタを共有して抽出"""
    cl = (pd.concat([sub, ref]).assign(c=lambda x: x.date.astype(str) + x.venue.astype(str)))["c"].unique()
    g1 = sub.assign(c=sub.date.astype(str) + sub.venue.astype(str)).groupby("c")["ret"].agg(["sum", "size"]).reindex(cl).fillna(0)
    g0 = ref.assign(c=ref.date.astype(str) + ref.venue.astype(str)).groupby("c")["ret"].agg(["sum", "size"]).reindex(cl).fillna(0)
    out = []
    for _ in range(n):
        i = rng.integers(0, len(cl), len(cl))
        a1, a0 = g1.values[i], g0.values[i]
        out.append((a1[:, 0].sum() / a1[:, 1].sum() * 100, a0[:, 0].sum() / a0[:, 1].sum() * 100))
    o = np.array(out); return np.percentile(o[:, 0], [2.5, 97.5]), np.percentile(o[:, 0] - o[:, 1], [2.5, 97.5])
ref = band(te)
for name, sub in [("R1 上位20%&3-20%", band(te[te.x_in_7d >= cut])),
                  ("参考 上位10%", band(te[te.x_in_7d >= tr["x_in_7d"].quantile(0.9)])),
                  ("参考 下位20%", band(te[te.x_in_7d <= tr["x_in_7d"].quantile(0.2)]))]:
    ci, cid = boot(sub, ref)
    print(f"{name}: N={len(sub)} 的中率={sub.win.mean()*100:.2f}% ROI={sub.ret.mean()*100:.1f}% CI[{ci[0]:.1f},{ci[1]:.1f}] 対照ROI={ref.ret.mean()*100:.1f}%(N={len(ref)}) 差={sub.ret.mean()*100-ref.ret.mean()*100:+.1f}pt CI[{cid[0]:+.1f},{cid[1]:+.1f}]")
