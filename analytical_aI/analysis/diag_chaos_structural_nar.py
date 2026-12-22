"""オッズを使わない構造的な荒れやすさ Ĥ と、市場の混戦度 H の差 G=H−Ĥ が、勝ち馬の市場確率を説明するか(事前登録: memos/prereg_chaos_structural.md)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_chaos_structural_nar   (数分)
出力: 窓別の corr(H,Ĥ)、主検定 log pk(勝ち馬)~H+G の b2(z、窓別の符号)、Gの3分位別の「1番人気の実際勝率/市場の予測勝率」。
"""
import os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')); sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS
import lightgbm as lgb
from analytical_aI.data.loader import load_and_preprocess_data
from analytical_aI.config.index import DATA_PATH
df, _ = load_and_preprocess_data(str(DATA_PATH)); df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
d = P.build(df, 0, False, True); d["race_id"] = d["race_id"].astype(str)
d["p"] = (1 / d.odds_pre); d["p"] = d.p / d.groupby("race_id").p.transform("sum")
d["hh"] = -(d.p * np.log(d.p.clip(1e-9)))
d["win"] = d["label"].values == 3
agg = {"date": ("date", "first"), "H": ("hh", "sum"), "n": ("p", "size"), "venue": ("venue_code", "first"), "doy_sin": ("doy_sin", "first"), "doy_cos": ("doy_cos", "first")}
for c in ["distance", "track_type"]:
    if c in d.columns: agg[c] = (c, "first")
for c in ["prev_time_diff", "prev_rank_ratio", "rank_trend_5", "horse_track_win_rate", "prev_prize_median_5", "weight_carried", "age", "rt"]:
    if c in d.columns: agg[c + "_m"] = (c, "mean"); agg[c + "_s"] = (c, "std")
R = d.groupby("race_id").agg(**agg)
if "rt" in d.columns:
    t = d.groupby("race_id").rt.apply(lambda s: np.sort(s.dropna().values)[::-1]); R["rt_max"] = t.map(lambda a: a[0] if len(a) else np.nan); R["rt_gap"] = t.map(lambda a: a[0] - a[1] if len(a) > 1 else np.nan)
d["prank"] = d.groupby("race_id").odds_pre.rank(method="min"); d["fr"] = pd.to_numeric(d["rank"], errors="coerce")
R["winpop"] = d[d.win].groupby("race_id").prank.first()
R["top3pop"] = d[d.prank <= 3].groupby("race_id").fr.apply(lambda s: float((s <= 3).sum()))   # 人気上位3頭のうち3着以内に入った頭数
R["spear"] = d.dropna(subset=["fr"]).groupby("race_id").apply(lambda g: g.prank.corr(g.fr, method="spearman") if len(g) > 2 else np.nan)
w = d[d.win].groupby("race_id").p.first(); R["pw"] = w; fav = d.loc[d.groupby("race_id").p.idxmax()].set_index("race_id"); R["favwin"] = fav.win.astype(float); R["pfav"] = fav.p
R = R.dropna(subset=["pw"]).copy(); R["lpw"] = np.log(R.pw); R["date"] = pd.to_datetime(R.date)
feats = [c for c in R.columns if c not in ("date", "H", "pw", "favwin", "pfav", "lpw", "winpop", "top3pop", "spear")]
for c in ("track_type",): 
    if c in R.columns: R[c] = R[c].astype("category").cat.codes
R["venue"] = R.venue.astype(str).astype("category").cat.codes
parts = []
for i, (s0, e0) in enumerate(WINS):
    tr = R[R.date < pd.Timestamp(s0)]; te = R[(R.date >= pd.Timestamp(s0)) & (R.date < pd.Timestamp(e0))].copy()
    m = lgb.LGBMRegressor(n_estimators=100, num_leaves=8, learning_rate=0.05, verbose=-1, n_jobs=4).fit(tr[feats], tr.H)
    te["Hh"] = m.predict(te[feats]); te["G"] = te.H - te.Hh; te["w"] = i; te["race_id"] = te.index; parts.append(te)
    print(f"窓{i}: 学習{len(tr)}R テスト{len(te)}R corr(H,Ĥ)={te.H.corr(te.Hh):.3f}  R2={1 - ((te.H - te.Hh) ** 2).sum() / ((te.H - te.H.mean()) ** 2).sum():.3f}", flush=True)
T = pd.concat(parts, ignore_index=True)
def ols(sub):
    X = np.column_stack([np.ones(len(sub)), sub.H, sub.G] + [(sub.w == k).astype(float) for k in range(1, 4) if sub.w.nunique() > 1])
    y = sub.lpw.values; XtXi = np.linalg.inv(X.T @ X); b = XtXi @ X.T @ y; e = y - X @ b
    cl = pd.factorize(sub.date)[0]; S = np.zeros((X.shape[1],) * 2)
    for g in np.unique(cl):
        s = (X[cl == g] * e[cl == g][:, None]).sum(0); S += np.outer(s, s)
    V = XtXi @ S @ XtXi; return b[2], np.sqrt(V[2, 2])
b2, se = ols(T); print(f"\n主検定 log pk(勝ち馬) ~ H + G + 窓: b2={b2:+.4f} SE={se:.4f} z={b2 / se:+.2f}  (N={len(T)}レース)")
for i in range(4):
    s = T[T.w == i]; bb, ss = ols(s.assign(w=0)); print(f"  窓{i}: b2={bb:+.4f} z={bb / ss:+.2f}")
T["Gq"] = pd.qcut(T.G, 3, labels=["G低(市場は構造より1強)", "G中", "G高(市場は構造より混戦)"])
print("\nGの3分位別: レース数 / 1番人気の市場予測 / 実際の勝率 / 比")
for q, g in T.groupby("Gq", observed=True): print(f"  {q}: {len(g)} {g.pfav.mean():.3f} {g.favwin.mean():.3f} {g.favwin.mean() / g.pfav.mean():.3f}")

# ---- 事後の頑健性確認(事前登録の判定には使わない): Hを10分位ダミー+頭数ダミーで制御し、Ĥの係数が残るか。1番人気ROIをG別に。
def ols_ctrl(sub, cols):
    X = np.column_stack([np.ones(len(sub)), sub.G] + cols); y = sub.lpw.values; XtXi = np.linalg.pinv(X.T @ X); b = XtXi @ X.T @ y; e = y - X @ b
    cl = pd.factorize(sub.date)[0]; S = np.zeros((X.shape[1],) * 2)
    for g in np.unique(cl):
        s = (X[cl == g] * e[cl == g][:, None]).sum(0); S += np.outer(s, s)
    V = XtXi @ S @ XtXi; return b[1], np.sqrt(V[1, 1])
Hd = pd.get_dummies(pd.qcut(T.H, 10, labels=False), drop_first=True).astype(float).values
nd = pd.get_dummies(T.n.clip(upper=16), drop_first=True).astype(float).values
Wd = pd.get_dummies(T.w, drop_first=True).astype(float).values
b, s_ = ols_ctrl(T, [T.H.values[:, None], Hd, Wd]); print(f"\n[事後] H10分位ダミー+窓で制御: b(G)={b:+.4f} z={b / s_:+.2f}")
b, s_ = ols_ctrl(T, [T.H.values[:, None], Hd, nd, Wd]); print(f"[事後] さらに頭数ダミーで制御: b(G)={b:+.4f} z={b / s_:+.2f}")
print(f"[参考] G の標準偏差={T.G.std():.3f}、Ĥ の標準偏差={T.Hh.std():.3f}")
fo = d.loc[d.groupby("race_id").p.idxmax()].set_index("race_id")[["odds_pre", "win"]]
T = T.join(fo.rename(columns={"odds_pre": "fo", "win": "fw"}), on="race_id"); T["roi"] = T.fw.astype(float) * T.fo
print("[参考] Gの3分位別 1番人気の単勝ROI(odds_pre, 確定払戻は未使用)")
for q, g in T.groupby("Gq", observed=True): print(f"  {q}: ROI={g.roi.mean() * 100:.1f}% (SE {g.roi.std() / np.sqrt(len(g)) * 100:.1f})")

T.to_pickle(os.path.join(root, "data/cache/chaos_structural_T.pkl"))   # 別スクリプト diag_chaos_structural_outcome_nar.py が読む
