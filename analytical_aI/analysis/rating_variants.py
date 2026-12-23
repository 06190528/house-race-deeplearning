"""束Rの更新式の変更案を、勝ち馬NLL(2022-05〜2024-05、2窓)で比べる。rating_features.py は変えない(コピーして変更案を入れている)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.rating_variants [--check] [--workers 8]
  --check: 基準(K0=0.8,N0=15)だけ走らせ、a粗格子(従来)と連続最適化のNLLを表示(2.0396の再現確認)。
  なし: 全案×格子を走らせ、memos/logs/rating_variants.txt に表、data/cache/rating_variants.pkl に各案のレース別NLLを保存。
変更案: kmin(Kの下限)、gam(年齢ドリフト)、lam(休み明け縮約)。定義は memos/WORKLOG.md の 20261215 の項。2024-05以降のデータは使わない。
"""
import argparse, os, pickle, itertools, multiprocessing as mp
import numpy as np, pandas as pd
from scipy.optimize import minimize_scalar
from analytical_aI.data.rating_features import prep, CAP, KG
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
LO, MID, HI = [np.datetime64(x, "D").astype(np.int64) for x in ("2022-05-01", "2023-05-01", "2024-05-01")]
G = {}


def load():
    d = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"]
    d = d[["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried", "age"]].copy()
    d["race_id"] = d["race_id"].astype(str)
    d = d.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    return d[d["date"] < "2024-05-01"].reset_index(drop=True)


def init(d):
    hid, pool, dist, band, starts, days = prep(d)
    G.update(hid=hid, pool=pool, dist=dist, starts=starts, days=days, nh=hid.max() + 1, age=pd.to_numeric(d["age"], errors="coerce").values,
             t=pd.to_numeric(d["time"], errors="coerce").values, w=pd.to_numeric(d["weight_carried"], errors="coerce").values,
             rk=pd.to_numeric(d["rank"], errors="coerce").values)


def run_cfg(cfg):
    K0, N0, kmin, gam, lam = cfg[:5]; plc = cfg[5] if len(cfg) > 5 else 0; rng = np.random.default_rng(11)
    hid, pool, dist, starts, days, nh, age, t, w, rk = [G[k] for k in ("hid", "pool", "dist", "starts", "days", "nh", "age", "t", "w", "rk")]
    R = np.zeros((4, nh)); N = np.zeros((4, nh)); last_day = np.full(nh, -10**9, dtype=np.int64)
    nrace = len(starts) - 1; race_days = days[starts[:-1]]; rows = []; i = 0
    while i < nrace:
        j = i
        while j < nrace and race_days[j] == race_days[i]: j += 1
        pend = []
        for q in range(i, j):
            a, b = starts[q], starts[q + 1]; ix = np.arange(a, b); h = hid[ix]; p = pool[a]; r = R[p, h]
            gap = np.where(last_day[h] < -10**8, 0.0, days[a] - last_day[h].astype(float)); re = r.copy(); ag = age[ix]
            if plc: pm_ = rng.permutation(len(ix)); gap = gap[pm_]; ag = ag[pm_]       # プラセボ: レース内で間隔・年齢を馬の間で入れ替え
            if gam: re = re + gam * np.clip(4.5 - np.nan_to_num(ag, nan=4.5), -3, 1.5) * np.minimum(gap, 365) / 365
            if lam > 0: re = re * np.exp(-lam * np.maximum(gap - 90, 0) / 365)
            elif lam < 0: mu = re.mean(); re = mu + (re - mu) * np.exp(lam * np.maximum(gap - 90, 0) / 365)   # lam<0: 縮約先をレース内平均に(事後の追加案)
            e = re - re.mean()
            if LO <= race_days[q] < HI and len(ix) >= 4 and (rk[ix] == 1).sum() == 1: rows.append((race_days[q], re, int(np.flatnonzero(rk[ix] == 1)[0]), p, np.c_[np.nan_to_num(ag, nan=4.5) - np.nanmean(np.where(np.isfinite(ag), ag, np.nan)) if np.isfinite(ag).any() else np.zeros(len(ix)), np.log1p(np.maximum(gap - 90, 0))], gap.max()))
            dt = t[ix] - t[ix].min(); dk = max(dist[a] if np.isfinite(dist[a]) else 1600.0, 800.0) / 1000.0
            wm = np.nanmean(w[ix]) if np.isfinite(w[ix]).any() else 0.0
            adj = dt / dk - KG * np.where(np.isfinite(w[ix]), w[ix] - wm, 0.0)
            y = -np.clip(np.nan_to_num(adj, nan=CAP), 0, CAP); yc = y - y.mean()
            pend.append((p, h, a, re - r, yc - e, np.maximum(kmin, K0 / (1.0 + N[p, h] / N0))))
        for p, h, a, dr, resid, K in pend:
            R[p, h] += dr + K * resid; N[p, h] += 1; last_day[h] = days[a]
        i = j
    return rows


def fit_a(rows):
    rs = np.concatenate([x[1] for x in rows]); off = np.r_[0, np.cumsum([len(x[1]) for x in rows])]; wi = np.array([x[2] for x in rows]) + off[:-1]
    def per_race(a):
        z = a * rs; m = np.maximum.reduceat(z, off[:-1]); lse = m + np.log(np.add.reduceat(np.exp(z - np.repeat(m, np.diff(off))), off[:-1]))
        return -(z[wi] - lse)
    res = minimize_scalar(lambda la: per_race(np.exp(la)).mean(), bounds=(-3, 3), method="bounded")
    coarse = min(per_race(a).mean() for a in (0.5, 1, 2, 4, 8))
    return np.exp(res.x), per_race(np.exp(res.x)), coarse


def fit_wide(rows):
    """土台を softmax(a*r + b*agedev + c*g(gap)) に広げて(年齢・間隔はモデルが元々持つ情報)、a,b,c を最適化。"""
    from scipy.optimize import minimize
    rs = np.concatenate([x[1] for x in rows]); F = np.concatenate([x[4] for x in rows]); off = np.r_[0, np.cumsum([len(x[1]) for x in rows])]; wi = np.array([x[2] for x in rows]) + off[:-1]
    def per_race(th):
        z = np.exp(th[0]) * rs + th[1] * F[:, 0] + th[2] * F[:, 1]; m = np.maximum.reduceat(z, off[:-1]); lse = m + np.log(np.add.reduceat(np.exp(z - np.repeat(m, np.diff(off))), off[:-1])); return -(z[wi] - lse)
    r = minimize(lambda th: per_race(th).mean(), [0.5, 0.0, 0.0], method="Nelder-Mead", options={"xatol": 1e-4, "fatol": 1e-8, "maxiter": 400})
    return r.x, per_race(r.x)


def work2(cfg):
    rows = run_cfg(cfg); a, nll, coarse = fit_a(rows); th, nllw = fit_wide(rows)
    return cfg, a, nll, nllw, th, np.array([x[0] for x in rows]), np.array([x[3] for x in rows]), np.array([x[5] for x in rows])


def checks(workers):
    import collections
    d = load(); d["ym"] = d["date"].dt.strftime("%Y-%m"); d["lg"] = np.where(d["race_id"].str[4:6].astype(int) > 10, "NAR", "JRA")
    cnt = d[(d["date"] >= "2022-05-01")].groupby(["ym", "lg"])["race_id"].nunique().unstack(fill_value=0)
    out = ["# 月別レース数(2022-05〜2024-04、プール別)。極端に少ない月=データの穴", cnt.T.to_string()]
    B = (0.8, 15.0, 0.0, 0.0, 0.0)
    cfgs = [B, (0.8, 10.0, 0.0, 0.12, 0.0), (0.8, 15.0, 0.0, 0.0, 1.0)] + [(k, n, 0.0, 0.12, 1.0) for k in (0.6, 0.8, 1.0) for n in (10.0, 15.0, 25.0)] \
        + [(0.8, 10.0, 0.0, 0.12, 0.0, 1), (0.8, 15.0, 0.0, 0.0, 1.0, 1), (0.8, 15.0, 0.0, 0.0, 0.0, 1)]
    with mp.get_context("fork").Pool(workers) as pl: res = pl.map(work2, cfgs, chunksize=1)
    base = res[0]
    out.append("\n# 広げた土台(a*r + b*agedev + c*g(gap))での比較。差=案-基準(K0=0.8,N0=15)。負が改善。rはレーティング単独、wideは広げた土台")
    out.append(f"{'cfg(K0,N0,kmin,γ,λ,plc)':<34}{'r単独NLL':>10}{'wide NLL':>10}{'差(単独)':>10}{'差(wide)':>10}   th(log a,b,c)")
    for c, a, nll, nllw, th, dd, pool, mg in res:
        out.append(f"{str(c):<34}{nll.mean():>10.5f}{nllw.mean():>10.5f}{(nll-base[2]).mean():>10.5f}{(nllw-base[3]).mean():>10.5f}   {np.round(th,3)}")
    cand = res[2]; dd, pool, mg = cand[5], cand[6], cand[7]; diff = cand[2] - base[2]
    out.append("\n# λ=1.0 の対の差(基準比)の内訳(負が改善)")
    for nm, mask in (("JRA芝", pool == 0), ("JRAダ", pool == 1), ("NAR芝", pool == 2), ("NARダ", pool == 3), ("出走表に90日超の休み明けあり", mg >= 90), ("全馬90日以内", mg < 90)):
        out.append(f"{nm:<28} n={mask.sum():>6} 平均差={diff[mask].mean():+.5f}")
    ym = pd.Series(dd).map(lambda x: str(np.datetime64(int(x), 'D'))[:7]); g = pd.Series(diff).groupby(ym.values).agg(["mean", "count"])
    out.append("月別(平均差、レース数): " + " ".join(f"{k}:{v['mean']:+.4f}({int(v['count'])})" for k, v in g.iterrows()))
    txt = "\n".join(out); print(txt); open(os.path.join(root, "memos/logs/rating_variants_checks.txt"), "w").write(txt + "\n")


def work(cfg):
    rows = run_cfg(cfg); a, nll, coarse = fit_a(rows)
    return cfg, a, nll, coarse, np.array([x[0] for x in rows]), np.array([x[3] for x in rows]), np.array([x[5] for x in rows])


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--check", action="store_true"); ap.add_argument("--checks", action="store_true"); ap.add_argument("--ext", action="store_true", help="事後の拡張格子"); ap.add_argument("--workers", type=int, default=8); A = ap.parse_args()
    init(load())
    if A.checks: checks(A.workers); return
    if A.check:
        cfg, a, nll, coarse, dd, *_ = work((0.8, 15.0, 0.0, 0.0, 0.0)); print(f"基準 K0=0.8 N0=15: 連続a={a:.3f} NLL={nll.mean():.5f} / 粗格子a NLL={coarse:.5f} (従来値2.0396) レース={len(nll)}"); return
    grid = list(itertools.product((0.6, 0.8, 1.0), (10.0, 15.0, 25.0)))
    if A.ext:   # 事後の拡張(WORKLOG 20261215 結果1)。基準+拡張案のみ
        cfgs = [(k, n, 0.0, 0.0, 0.0) for k, n in grid] + [(k, n, 0.0, g, 0.0) for k, n in grid for g in (0.05, 0.08, 0.12)] \
            + [(k, n, 0.0, 0.0, l) for k, n in grid for l in (1.0, 1.5, 2.5, -0.3, -0.6, -1.0)]
        with mp.get_context("fork").Pool(A.workers) as pool_: res = pool_.map(work, cfgs, chunksize=1)
        pickle.dump(res, open(os.path.join(root, "data/cache/rating_variants_ext.pkl"), "wb")); report(res, "rating_variants_ext.txt"); return
    cfgs = [(k, n, 0.0, 0.0, 0.0) for k, n in grid] + [(k, n, km, 0.0, 0.0) for k, n in grid for km in (0.1, 0.2, 0.3)] \
        + [(k, n, 0.0, g, 0.0) for k, n in grid for g in (0.01, 0.02, 0.03)] + [(k, n, 0.0, 0.0, l) for k, n in grid for l in (0.1, 0.3, 0.6)]
    with mp.get_context("fork").Pool(A.workers) as pool_: res = pool_.map(work, cfgs, chunksize=1)
    pickle.dump(res, open(os.path.join(root, "data/cache/rating_variants.pkl"), "wb"))
    report(res)


def report(res, fn="rating_variants.txt"):
    ref = {c[:2]: nll for c, a, nll, _, *__ in res if c[2:] == (0.0, 0.0, 0.0)}
    dd = res[0][4]; out = []
    base_best = min(ref, key=lambda k: ref[k].mean()); b = ref[base_best]; out.append(f"基準(同格子の最良) K0,N0={base_best} NLL={b.mean():.5f} (レース{len(b)}) / 基準の格子全体 {min(v.mean() for v in ref.values()):.5f}〜{max(v.mean() for v in ref.values()):.5f}")
    h = len(b); w1 = dd < MID; w2 = ~w1
    def cs(diff, mask):
        x = pd.Series(diff[mask]).groupby(dd[mask]).agg(["sum", "count"]); n = x["count"].sum(); m = x["sum"].sum() / n
        return m, np.sqrt(((x["sum"] - m * x["count"]) ** 2).sum()) / n
    out.append(f"{'案':<22}{'最良K0,N0':>12}{'a':>6}{'NLL':>9}{'差(全)':>9}{'W1差':>9}{'SE':>7}{'W2差':>9}{'SE':>7}   (差=案-基準最良。負が改善)")
    for fam, idx in (("kmin", 2), ("gam", 3), ("lam", 4)):
        for v in sorted({c[idx] for c, *_ in res if c[idx] != 0}, key=abs):
            cand = [(c, a, nll) for c, a, nll, _, *__ in res if c[idx] == v and all(c[k] == 0 for k in (2, 3, 4) if k != idx)]; c, a, nll = min(cand, key=lambda x: x[2].mean()); d = nll - b
            m1, s1 = cs(d, w1); m2, s2 = cs(d, w2)
            out.append(f"{fam+'='+str(v):<22}{str(c[:2]):>12}{a:>6.2f}{nll.mean():>9.5f}{d.mean():>9.5f}{m1:>9.5f}{s1:>7.5f}{m2:>9.5f}{s2:>7.5f}")
    txt = "\n".join(out); print(txt); open(os.path.join(root, "memos/logs/" + fn), "w").write(txt + "\n")


if __name__ == "__main__":
    main()
