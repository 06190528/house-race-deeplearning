"""束Q(昇級・降級)の列を作り data/cache/extra_Q.pkl に保存。定義は memos/prereg_q.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_q [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体と一致するか(不一致行数0か)を表示(保存しない)。
キー (race_id, horse_number)。過去走は当日より厳密に前のみ。オッズ不使用。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["q_chg", "q_dev5", "q_up_win", "q_down_rate5"]


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][["race_id", "horse_id", "horse_number", "date", "rank", "race_grade"]].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int)
    for c in ["rank", "race_grade"]: d[c] = pd.to_numeric(d[c], errors="coerce")
    return d.sort_values(["horse_id", "date", "race_id"], kind="stable").reset_index(drop=True)


def compute(d):
    hid = pd.factorize(d["horse_id"].astype(str))[0]; days = d["date"].values.astype("datetime64[D]").astype(np.int64)
    g = d["race_grade"].values.astype(float); rk = d["rank"].values.astype(float); n = len(d)
    o = {c: np.full(n, np.nan) for c in COLS}
    starts = np.r_[0, np.flatnonzero(np.diff(hid)) + 1, n]
    for a, b in zip(starts[:-1], starts[1:]):
        dd = days[a:b]; pk = np.searchsorted(dd, dd, side="left"); gg = g[a:b]; rr = rk[a:b]
        # 各走について「前走より上のクラスへ上がったか」「下がったか」(走jの直前走=j-1。同日複数走は無視できるほど稀)
        prevg = np.r_[np.nan, gg[:-1]]; up = gg > prevg; down = gg < prevg; ok = np.isfinite(gg) & np.isfinite(prevg)
        for k in range(b - a):
            p = pk[k]; i = a + k
            if p == 0 or not np.isfinite(gg[k]): continue
            if np.isfinite(gg[p - 1]): o["q_chg"][i] = gg[k] - gg[p - 1]
            v = gg[max(0, p - 5):p]; v = v[np.isfinite(v)]
            if len(v): o["q_dev5"][i] = gg[k] - v.mean()
            # 過去(j<p)の上昇走での複勝率
            idx = np.flatnonzero(ok[:p] & up[:p] & np.isfinite(rr[:p]))
            if len(idx): o["q_up_win"][i] = (rr[idx] <= 3).mean()
            lo = max(1, p - 5); idx = np.arange(lo, p); idx = idx[ok[idx]]
            if len(idx): o["q_down_rate5"][i] = down[idx].mean()
    return pd.DataFrame(o)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load(); full = compute(d0)
    if a.selftest:
        m = (d0["date"] < "2025-06-01").values; o = compute(d0[m].reset_index(drop=True)); f = full[m].reset_index(drop=True)
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values, f[c].values, equal_nan=True)).sum()) for c in COLS}); return
    out = pd.concat([d0[["race_id", "horse_number"]].reset_index(drop=True), full], axis=1)
    assert not out.duplicated(["race_id", "horse_number"]).any()
    out.to_pickle(os.path.join(root, "data/cache/extra_Q.pkl")); print(out.shape, out[COLS].notna().mean().round(3).to_dict()); print(out[COLS].describe().T)


if __name__ == "__main__":
    main()
