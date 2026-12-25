"""対照: 保存済み B2 の seed100・200 の平均(10本)が5本よりどれだけ良いか / 着順ラベルの件数。学習なし"""
import numpy as np, labkit as K
D = K.load()
for c in (3, 2, 1): n = np.bincount(D.race, D.lab == c); print("label", c, "1レースの頭数の分布", np.bincount(n.astype(int))[:4])
print("欠損", float(np.isnan(np.asarray(D.X[::50])).mean()), "of 0以下", int((D.of <= 0).sum()), int((~np.isfinite(D.lpf)).sum()))
P = {i: (K.base(D, i, seed=100) + K.base(D, i, seed=200)) / 2 for i in range(4)}
K.compare(D, P, "対照: B2 10本平均", note="確率の平均")
