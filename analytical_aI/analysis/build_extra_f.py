"""束F(レース内の展開の構成)の列を作り data/cache/extra_F.pkl に保存。定義は memos/prereg_f.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_f [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
キー (race_id, horse_number)。過去は日付厳密前。オッズ不使用。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["f_e", "f_e_rel", "f_nfront", "f_ahead", "f_lone", "f_front_share"]
TH = 0.30


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][["race_id", "horse_id", "horse_number", "date", "corner_passing"]].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int); d["horse_id"] = d["horse_id"].astype(str)
    return d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)


def compute(d):
    fs = d.groupby("race_id")["horse_number"].transform("size").values.astype(float)
    first = np.array([c[0] if len(c) else np.nan for c in d["corner_passing"]], dtype=float); pr = first / fs
    h = d.assign(_pr=pr, _o=np.arange(len(d))).sort_values(["horse_id", "date", "race_id"], kind="stable")
    hid = h["horse_id"].values; dates = h["date"].values.astype("datetime64[D]").astype(np.int64); v = h["_pr"].values; o = h["_o"].values
    e = np.full(len(d), np.nan); starts = np.r_[0, np.flatnonzero(hid[1:] != hid[:-1]) + 1, len(h)]
    for a, b in zip(starts[:-1], starts[1:]):
        dt = dates[a:b]; vv = v[a:b]; oo = o[a:b]; pk = np.searchsorted(dt, dt, side="left")
        for k in range(b - a):
            p = pk[k]
            if p == 0: continue
            w = vv[max(0, p - 5):p]; w = w[np.isfinite(w)]
            if len(w): e[oo[k]] = w.mean()
    r = pd.DataFrame({"race_id": d["race_id"].values, "horse_number": d["horse_number"].values, "e": e})
    g = r.groupby("race_id")["e"]; r["f_e"] = r["e"]; r["f_e_rel"] = r["e"] - g.transform("mean")
    front = (r["e"] < TH).astype(float).where(r["e"].notna()); tot = front.groupby(r["race_id"]).transform("sum")
    r["f_nfront"] = tot - front.fillna(0)
    r["f_ahead"] = g.transform(lambda s: s.rank(method="min") - 1)   # 自分より小さい e の馬の数
    r["f_ahead"] = r["f_ahead"].where(r["e"].notna())
    r["f_lone"] = ((r["e"] < TH) & (r["f_nfront"] == 0)).astype(float).where(r["e"].notna())
    r["f_front_share"] = tot / g.transform("count").replace(0, np.nan)
    return r[["race_id", "horse_number"] + COLS]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load()
    if a.selftest:
        full = compute(d0); m = (d0["date"] < "2025-06-01").values
        o = compute(d0[m].reset_index(drop=True)); f = full[m].reset_index(drop=True)
        print("切り詰め: 行数", len(o), "不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in COLS}); return
    out = compute(d0); assert not out.duplicated(["race_id", "horse_number"]).any()
    out.to_pickle(os.path.join(root, "data/cache/extra_F.pkl")); print(out.shape, out[COLS].notna().mean().round(3).to_dict()); print(out[COLS].describe().T.iloc[:, [1, 2, 3, 7]])


if __name__ == "__main__":
    main()
