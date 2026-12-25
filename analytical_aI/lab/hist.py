"""過去走の「売れ方」の履歴(当日より前の日だけ)。python hist.py → hist.npy(行は X.npy と同じ)
馬: 前走と直近3走平均の mt(6券種)・発走5分前→確定の資金の動き・前走の確定の支持と今の支持の差・着順の残差。
騎手・調教師: それまでの資金の動き・mt(馬連・3連単)・残差の平均(件数で縮める)。
最後に 2025-06-01 以降を捨てて作り直し、それより前の値が一致するかを確かめる(切り詰め検査)。"""
import numpy as np, pandas as pd, labkit as K
D = K.load(); mt = np.load("mt.npy")
x = pd.read_pickle("ids.pkl.gz"); x = x[x.horse_number.notna()].copy(); x["horse_number"] = x.horse_number.astype(int); x = x.drop_duplicates(["race_id", "horse_number"])
x.index = pd.MultiIndex.from_arrays([x.race_id.astype(str), x.horse_number]); ix = pd.MultiIndex.from_arrays([D.rid.astype(str), D.hn])
ids = x[["jockey_id", "trainer_id"]].reindex(ix)


def make(n):
    R = D.race[:n]
    def q(o):
        p = 1 / np.where(o[:n] > 0, o[:n], np.nan); s = np.bincount(R, np.nan_to_num(p))[R]; return p / s
    q5, qf = q(D.odds), q(D.of)
    d = pd.DataFrame(dict(h=D.hid[:n], j=ids.jockey_id.astype(str).values[:n], t=ids.trainer_id.astype(str).values[:n], date=D.date[:n]))
    base = {f"mt{k}": mt[:n, k] for k in range(6)}
    base.update(drift=np.log(qf) - np.log(q5), lqf=np.log(qf), res=D.y[:n] - qf)
    d = d.assign(**base); cols = list(base); out = {}
    g = d.groupby("h", sort=False); prev = g[cols].shift(1); same = (g.date.shift(1) == d.date).values
    for c in cols:
        a = prev[c].values.copy(); a[same] = np.nan; out["h1_" + c] = a
        r = pd.concat([g[c].shift(k) for k in (1, 2, 3)], axis=1).mean(axis=1).values.copy(); r[same] = np.nan; out["h3_" + c] = r
    out["h_support"] = np.log(q5) - out["h1_lqf"]
    out["h_days"] = (d.date - g.date.shift(1)).dt.days.values
    for key in ("j", "t"):
        for c in ("drift", "mt1", "mt5", "res"):
            a = d.assign(v=d[c].fillna(0), m=d[c].notna().astype(float)).groupby([key, "date"], sort=True)[["v", "m"]].sum()
            cum = a.groupby(level=0).cumsum() - a   # 当日分を除く
            val = (cum.v / (cum.m + 30)).where(cum.m > 0)
            out[key + "_" + c] = val.reindex(pd.MultiIndex.from_arrays([d[key], d.date])).values
    return np.column_stack(list(out.values())).astype("float32"), list(out)


assert pd.Series(D.date).is_monotonic_increasing
F, names = make(len(D.y)); np.save("hist.npy", F); print("hist", F.shape, "有限率の最小", np.isfinite(F).mean(0).min().round(3))
n = int((D.date < np.datetime64("2025-06-01")).sum()); G, _ = make(n)
diff = np.abs(np.nan_to_num(F[:n]) - np.nan_to_num(G)).max(0); print("切り詰め検査 最大差", float(diff.max()), "欠けの違い", int((np.isnan(F[:n]) != np.isnan(G)).sum()))
