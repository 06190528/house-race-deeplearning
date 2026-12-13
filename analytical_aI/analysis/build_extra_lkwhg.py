"""束L・K・W・H・Gの列を作り、data/cache/extra_{L,K,W,H,G}.pkl に保存する。定義は memos/prereg_lkwhg.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_lkwhg [--selftest]
  --selftest: 2025-06-01以前に切り詰めて作り直し、全体で作った値と一致するか(不一致行数0か)を表示する(保存しない)。
前提: data/cache/preprocessed.pkl に rt(束R)がある。キーは (race_id, horse_number)。
リーク: 馬ごとの過去は「当日より厳密に前」の行だけ。束Hは、今回の日付より前に次走が終わった相手のdeltaだけ。オッズ・人気は使わない。
"""
import argparse, os, pickle
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = {"L": ["l_gap1", "l_gap3", "l_gap_max5", "l_pos3", "l_t3f_rate5"],
        "K": ["k_last", "k_mean3", "k_best5", "k_ewm", "k_rel"],
        "W": ["w_wc_delta", "w_wc_dev", "w_hw_dev", "w_hw_best"],
        "H": ["h_f1_delta", "h_f1_n", "h_f2_delta", "h_f3_mean"],
        "G": ["g_sd5", "g_big_rate", "g_prev_big", "g_rebound"]}
NEED = ["race_id", "horse_id", "horse_number", "date", "rank", "distance", "venue_code", "track_type", "last_3f", "corner_passing",
        "weight_carried", "horse_weight", "rt"]
MIN_BASE = 200


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"][NEED].copy()
    d["race_id"] = d["race_id"].astype(str); d["horse_number"] = d["horse_number"].astype(int)
    for c in ["rank", "distance", "last_3f", "weight_carried", "horse_weight"]: d[c] = pd.to_numeric(d[c], errors="coerce")
    d["venue"] = d["venue_code"].astype(str); d["surf"] = (d["track_type"].astype(str) != "芝").astype(int)
    d["c_last"] = d["corner_passing"].map(lambda x: float(x[-1]) if isinstance(x, (list, tuple, np.ndarray)) and len(x) else np.nan)
    return d.sort_values(["horse_id", "date", "race_id"], kind="stable").reset_index(drop=True)


def run_level(d):
    """各走そのものの量(その走のレース内の情報。過去走としてのみ使う)。"""
    g = d.groupby("race_id")
    d["fs"] = g["rank"].transform("size").astype(float)
    d["l3r"] = g["last_3f"].rank(method="average", ascending=True)
    d["l_gap_run"] = (d["rank"] - d["l3r"]) / d["fs"]
    d["l_pos_run"] = (d["c_last"] - d["rank"]) / d["fs"]
    d["l_t3_run"] = (d["l3r"] <= 3).astype(float).where(d["l3r"].notna())
    d["rr"] = d["rank"] / d["fs"]
    # K: (場,芝ダ,距離)別の基準(当日より前の同キー全出走の上がり3F平均)と日別の馬場差
    key = pd.factorize(pd.Series(list(zip(d["venue"], d["surf"], d["distance"]))))[0]; d["_k"] = key
    s = d[["_k", "date", "last_3f"]].copy()
    gg = s.groupby(["_k", "date"]).agg(sm=("last_3f", "sum"), cn=("last_3f", "count")).reset_index().sort_values("date", kind="stable")
    cs = gg.groupby("_k")[["sm", "cn"]].cumsum(); gg["sm"] = cs["sm"] - gg["sm"]; gg["cn"] = cs["cn"] - gg["cn"]
    gg["bl"] = np.where(gg["cn"] >= MIN_BASE, gg["sm"] / np.maximum(gg["cn"], 1), np.nan)
    d["_o"] = np.arange(len(d))
    m = d[["_o", "_k", "date"]].merge(gg[["_k", "date", "bl"]], on=["_k", "date"], how="left").sort_values("_o")
    d["bl"] = m["bl"].values
    d["race_med"] = d.groupby("race_id")["last_3f"].transform("median")
    d["dev"] = d["race_med"] - d["bl"]
    rd = d.drop_duplicates("race_id")[["race_id", "date", "venue", "surf", "dev"]]
    de = rd.groupby(["date", "venue", "surf"])["dev"].mean().rename("day_eff").reset_index()
    d = d.merge(de, on=["date", "venue", "surf"], how="left").sort_values("_o").reset_index(drop=True)
    d["k_run"] = -(d["last_3f"] - d["bl"] - d["day_eff"])
    return d


def per_horse(d):
    hid = pd.factorize(d["horse_id"].astype(str))[0]; days = d["date"].values.astype("datetime64[D]").astype(np.int64)
    A = {c: d[c].values for c in ["l_gap_run", "l_pos_run", "l_t3_run", "k_run", "rr", "weight_carried", "horse_weight", "rank"]}
    names = [c for k in "LKWG" for c in COLS[k] if c != "k_rel"]
    n = len(d); o = {c: np.full(n, np.nan) for c in names}
    starts = np.r_[0, np.flatnonzero(np.diff(hid)) + 1, n]
    nm = np.nanmean
    for a, b in zip(starts[:-1], starts[1:]):
        dd = days[a:b]; pk = np.searchsorted(dd, dd, side="left")
        lg, lp, lt, kr, rr, wc, hw, rk = (A[c][a:b] for c in ["l_gap_run", "l_pos_run", "l_t3_run", "k_run", "rr", "weight_carried", "horse_weight", "rank"])
        for k in range(b - a):
            p = pk[k]; i = a + k
            if p == 0: continue
            def last(x, m):
                v = x[max(0, p - m):p]; v = v[np.isfinite(v)]; return v
            v = last(lg, 1)
            if len(v): o["l_gap1"][i] = lg[p - 1] if np.isfinite(lg[p - 1]) else np.nan
            v = last(lg, 3); o["l_gap3"][i] = v.mean() if len(v) else np.nan
            v = last(lg, 5); o["l_gap_max5"][i] = v.max() if len(v) else np.nan
            v = last(lp, 3); o["l_pos3"][i] = v.mean() if len(v) else np.nan
            v = last(lt, 5); o["l_t3f_rate5"][i] = v.mean() if len(v) else np.nan
            kp = kr[:p]
            if np.isfinite(kp[-1]): o["k_last"][i] = kp[-1]
            v = last(kr, 3); o["k_mean3"][i] = v.mean() if len(v) else np.nan
            v = last(kr, 5); o["k_best5"][i] = v.max() if len(v) else np.nan
            ok = np.isfinite(kp)
            if ok.any():
                w = 0.5 ** ((p - 1 - np.arange(p)) / 2.0); o["k_ewm"][i] = (kp[ok] * w[ok]).sum() / w[ok].sum()
            # W
            wp = wc[:p]; wp = wp[np.isfinite(wp)]
            if np.isfinite(wc[p - 1]) and np.isfinite(wc[k]): o["w_wc_delta"][i] = wc[k] - wc[p - 1]
            if len(wp) >= 2 and np.isfinite(wc[k]): o["w_wc_dev"][i] = wc[k] - wp.mean()
            hp = hw[:p]; hp_ = hp[np.isfinite(hp)]
            if len(hp_) >= 3 and np.isfinite(hw[k]): o["w_hw_dev"][i] = hw[k] - hp_.mean()
            rp = rk[:p]
            if np.isfinite(rp).any() and np.isfinite(hw[k]):
                best = np.nanmin(rp); j = np.flatnonzero(rp == best)[-1]
                if np.isfinite(hp[j]): o["w_hw_best"][i] = hw[k] - hp[j]
            # G
            rp_ = rr[:p]; rp_ = rp_[np.isfinite(rp_)]
            v = last(rr, 5)
            if len(v) >= 3: o["g_sd5"][i] = v.std()
            if len(rp_) >= 3: o["g_big_rate"][i] = (rp_ > 0.6).mean()
            if np.isfinite(rr[p - 1]): o["g_prev_big"][i] = float(rr[p - 1] > 0.6)
            big = np.flatnonzero(rr[:p - 1] > 0.6) if p >= 2 else np.array([], dtype=int)
            if len(big) >= 2:
                nxt = rr[big + 1]; nxt = nxt[np.isfinite(nxt)]
                if len(nxt) >= 2: o["g_rebound"][i] = nxt.mean()
    return pd.DataFrame(o)


def horse_H(d):
    """束H。d は馬ごと順。相手oの次走が今回の日付より前に終わっているdeltaだけ使う。"""
    n = len(d); hid = pd.factorize(d["horse_id"].astype(str))[0]; rid = pd.factorize(d["race_id"])[0]
    same_next = np.r_[hid[1:] == hid[:-1], False]
    rt = d["rt"].values; day = d["date"].values.astype("datetime64[D]").astype(np.int64)
    nd = np.where(same_next, np.r_[day[1:], 0], -1); nrt = np.where(same_next, np.r_[rt[1:], np.nan], np.nan)
    delta = nrt - rt; ok = np.isfinite(delta) & (nd >= 0)
    T = pd.DataFrame({"r": rid[ok], "o": hid[ok], "nd": nd[ok], "delta": delta[ok]})
    out = {}
    lagmeans = []
    for lag in (1, 2, 3):
        prev_ok = np.r_[np.zeros(lag, bool), (hid[lag:] == hid[:-lag])] if n > lag else np.zeros(n, bool)
        rprev = np.r_[np.full(lag, -1), rid[:-lag]]
        qi = np.flatnonzero(prev_ok)
        Q = pd.DataFrame({"i": qi, "r": rprev[qi], "D": day[qi], "h": hid[qi]})
        M = Q.merge(T, on="r"); M = M[(M["nd"] < M["D"]) & (M["o"] != M["h"])]
        g = M.groupby("i")["delta"].agg(["mean", "size"])
        mean = np.full(n, np.nan); cnt = np.full(n, np.nan); mean[g.index.values] = g["mean"].values; cnt[g.index.values] = g["size"].values
        lagmeans.append(mean)
        if lag == 1: out["h_f1_delta"] = mean; out["h_f1_n"] = cnt
        if lag == 2: out["h_f2_delta"] = mean
    out["h_f3_mean"] = np.nanmean(np.vstack(lagmeans), axis=0)
    return pd.DataFrame(out)


def compute(d):
    d = run_level(d)
    ph = per_horse(d); h = horse_H(d)
    res = pd.concat([ph, h], axis=1)
    # k_rel: 同レース出走馬のk_mean3の平均との差
    res["race_id"] = d["race_id"].values
    res["k_rel"] = res["k_mean3"] - res.groupby("race_id")["k_mean3"].transform("mean")
    return res.drop(columns="race_id"), d


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--selftest", action="store_true"); a = ap.parse_args()
    d0 = load(); allc = [c for v in COLS.values() for c in v]
    import warnings; warnings.filterwarnings("ignore")
    full, dd = compute(d0.copy())
    if a.selftest:
        m = (d0["date"] < "2025-06-01").values; sub = d0[m].reset_index(drop=True); o, _ = compute(sub); f = full[m].reset_index(drop=True)
        print("切り詰め: 不一致行数", {c: int((~np.isclose(o[c].values.astype(float), f[c].values.astype(float), equal_nan=True)).sum()) for c in allc}); return
    key = d0[["race_id", "horse_number"]].reset_index(drop=True)
    for k, cs in COLS.items():
        o = pd.concat([key, full[cs].reset_index(drop=True)], axis=1); assert not o.duplicated(["race_id", "horse_number"]).any()
        o.to_pickle(os.path.join(root, f"data/cache/extra_{k}.pkl")); print(k, o.shape, o[cs].notna().mean().round(3).to_dict())


if __name__ == "__main__":
    main()
