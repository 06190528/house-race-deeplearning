"""各列が、確定オッズの残差(勝ち - 確定オッズの確率)と、5分前オッズの残差に、どれだけ結びつくか(レース内の差、z値)。年別。混入の疑いを探す診断。2025-10-19 より前だけ。
使い方: python resid_scan.py   → 画面と resid_scan.csv"""
import numpy as np, pandas as pd, labkit as K
D = K.load(); n = int((D.date < np.datetime64("2025-10-19")).sum()); r = D.race[:n]; pf, pk = np.exp(D.lpf[:n]), np.exp(D.lpk[:n]); y = D.y[:n].astype(float)
nw = np.bincount(r, y)[r]; use = nw == 1; yr = D.date[:n].astype("datetime64[Y]").astype(int) + 1970; ps = [(2021, 2022), (2023, 2023), (2024, 2024), (2025, 2025)]
out = []
for j, c in enumerate(D.feats):
    if c in D.maps: continue
    x = np.asarray(D.X[:n, j], float); ok = np.isfinite(x) & use; lo, hi = np.quantile(x[ok], [.005, .995]); x = np.clip(np.where(ok, x, 0), lo, hi) * ok
    row = {"col": c}
    for nm, p in (("final", pf), ("t5", pk)):
        # 確率で重みづけたレース内平均を引く(softmax のスコア検定)
        W = p * ok; m = np.bincount(r, W * x) / np.maximum(np.bincount(r, W), 1e-12); d = (x - m[r]) * ok
        u = np.bincount(r, d * (y - p)); v = np.bincount(r, d * d * p); ry = np.zeros(r.max() + 1, int); ry[r] = yr
        row[nm] = u.sum() / np.sqrt(v.sum() + 1e-12)
        if nm == "final":
            for a, b in ps: k = (ry >= a) & (ry <= b); row[f"f{a}"] = u[k].sum() / np.sqrt(v[k].sum() + 1e-12)
    out.append(row)
T = pd.DataFrame(out); T.to_csv("resid_scan.csv", index=False); T["a"] = T.final.abs(); print(T.sort_values("a", ascending=False).head(45).drop(columns="a").round(1).to_string(index=False))
# 市場どうしの比較
for a, b in ps:
    k = (yr >= a) & (yr <= b) & use & (y > 0); print(a, b, "確定-5分前 log p", round(float((D.lpf[:n] - D.lpk[:n])[k].mean()), 4), "レース", int(k.sum()))
