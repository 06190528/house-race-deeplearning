"""実験台の学習器(LightGBM、市場 log確率からの残差)。Windows の work_lab で動かす。
使い方: python train.py <名前> <窓,窓> <seed,seed> [key=value ...]
  obj=win(既定。勝ち馬) / soft(教師 (1-alpha)*勝ち + alpha*確定オッズの確率。alpha=0.5) / pl(1〜3着。段の重み 1,.5,.25)
  refit=1  本数と温度を90/10で決め、その本数/0.9 で学習データ全部を使い直す
  half=日数  時間減衰の半減期
  add=<npyの名前,..>  work_lab/<名前>.npy(行は X と同じ並び、float32)を列に足す   lpk=1 市場の log確率とレース内順位を列に足す
  rel=1  相対値の無い数値列に、レース内の平均との差を足す
保存: preds/<名前>_w<窓>_s<seed>.npz (f=test行の木の出力、fv=検証行、best、vloss)。同じ名前・seedは飛ばす。
"""
import os, sys, time, json
import numpy as np, lightgbm as lgb
import labkit as K
NT = int(os.environ.get("OMP_NUM_THREADS", "3"))


def rel_cols(D):
    f = D.feats; has = {c[:-9] for c in f if c.endswith("_relative")} | {c[:-4] for c in f if c.endswith("_rel")}
    return [j for j, c in enumerate(f) if c not in D.maps and not c.endswith(("_relative", "_rel")) and c not in has]


def race_dev(X, race):
    r = race - race.min(); out = np.empty_like(X)
    for j in range(X.shape[1]):
        x = X[:, j]; ok = np.isfinite(x); s = np.bincount(r, np.where(ok, x, 0)); n = np.bincount(r, ok); m = s / np.maximum(n, 1); d = x - m[r]; d[n[r] < 2] = np.nan; out[:, j] = d
    return out


def matrix(D, idx, kw):
    P = [np.asarray(D.X[idx[0]:idx[-1] + 1])[idx - idx[0]]]
    if kw.get("lpk"):
        import pandas as pd
        P.append(np.c_[D.lpk[idx], pd.Series(D.lpk[idx]).groupby(D.race[idx]).rank(ascending=False).values].astype("float32"))
    if kw.get("rel"): P.append(race_dev(P[0][:, rel_cols(D)], D.race[idx]))
    for a in [x for x in kw.get("add", "").split(",") if x]: P.append(np.asarray(np.load(a + ".npy", mmap_mode="r")[idx]))
    return P[0] if len(P) == 1 else np.concatenate(P, 1)


def objective(D, idx, kw):
    """(勾配関数, 評価関数)。評価は obj に合わせる(pl は勝ち馬)"""
    race = D.race[idx]; y = D.y[idx].astype(float); r = race - race.min(); nw = np.bincount(r, y)[r]; o = kw.get("obj", "win"); al = float(kw.get("alpha", 0.5))
    w = np.ones(len(idx))
    if kw.get("half"): age = (D.date[idx].max() - D.date[idx]).astype("timedelta64[D]").astype(float); w = .5 ** (age / float(kw["half"]))
    if o == "soft": q = np.where(nw > 0, (1 - al) * y / np.maximum(nw, 1) + al * np.exp(D.lpf[idx]), 0.)
    else: q = y
    Y = np.bincount(r, q)[r]
    lab = D.lab[idx]
    def g(s, ds=None):
        p = K.softmax(s, race); G = p * Y - q; H = np.maximum(p * (1 - p) * Y, 1e-6)
        if o == "pl":
            left = np.ones(len(s), bool)
            for c, a in ((3, 1.), (2, .5), (1, .25)):
                if c < 3:
                    e = np.where(left, p, 0); z = np.bincount(r, e)[r]; pp = np.where(z > 1e-12, e / np.maximum(z, 1e-12), 0); yy = (lab == c).astype(float); ok = (np.bincount(r, yy)[r] == 1)
                    G += a * (pp - yy) * ok; H += a * np.maximum(pp * (1 - pp), 1e-6) * ok * left
                left &= lab != c
        return G * w, H * w
    def ev(s, ds=None):
        p = K.softmax(s, race); k = Y > 0; return "nll", float(-(q[k] * np.log(np.clip(p[k], 1e-12, None))).sum() / (q[k].sum())), False
    return g, ev


def go(D, name, i, seeds, kw):
    os.makedirs("preds", exist_ok=True); path = lambda s: f"preds/{name}_w{i}_s{s}.npz"; seeds = [s for s in seeds if not os.path.exists(path(s))]
    if not seeds: return
    t0 = time.time(); tr, te = K.window(D, i); t, v = K.split(D, tr); Xt = matrix(D, t, kw); nc = Xt.shape[1]; cats = D.cats
    prm = dict(D.hp, objective="none", metric="None", verbose=-1, num_threads=NT, feature_pre_filter=False)
    dt = lgb.Dataset(Xt, D.y[t], init_score=D.lpk[t], categorical_feature=cats, params=prm, free_raw_data=True).construct(); del Xt
    Xv = matrix(D, v, kw); dv = lgb.Dataset(Xv, D.y[v], init_score=D.lpk[v], reference=dt, categorical_feature=cats, params=prm).construct(); Xe = matrix(D, te, kw)
    g, _ = objective(D, t, kw); _, ev = objective(D, v, {k: x for k, x in kw.items() if k != "half"}); best = {}; fv = {}; fe = {}
    for s in seeds:
        m = lgb.train(dict(prm, seed=s, objective=lambda p, d: g(p)), dt, int(kw.get("rounds", 1000)), [dv], feval=lambda p, d: ev(p), callbacks=[lgb.early_stopping(50, verbose=False)]); best[s] = m.best_iteration; fv[s] = m.predict(Xv, num_iteration=best[s]); fe[s] = m.predict(Xe, num_iteration=best[s])
        if kw.get("save"): os.makedirs(kw["save"], exist_ok=True); m.save_model(f"{kw['save']}/{name}_s{s}.txt", num_iteration=best[s])
        if not kw.get("refit"): np.savez_compressed(path(s), f=fe[s].astype("float32"), fv=fv[s].astype("float32"), best=best[s])
        print(f"  {name} w{i} s{s} best {best[s]} 列{nc} {time.time() - t0:.0f}s", flush=True)
    if kw.get("refit"):
        del dt, dv; Xa = matrix(D, tr, kw); da = lgb.Dataset(Xa, D.y[tr], init_score=D.lpk[tr], categorical_feature=cats, params=prm, free_raw_data=True).construct(); del Xa; g, _ = objective(D, tr, kw)
        for s in seeds:
            m = lgb.train(dict(prm, seed=s, objective=lambda p, d: g(p)), da, int(round(best[s] / .9))); np.savez_compressed(path(s), f=m.predict(Xe).astype("float32"), fv=fv[s].astype("float32"), f90=fe[s].astype("float32"), best=best[s]); print(f"  {name} w{i} s{s} 再学習 {time.time() - t0:.0f}s", flush=True)


def scores(D, name, i, seeds, key="f"):
    """(検証行のスコア, test行のスコア) = 市場 log確率 + 木の出力の平均"""
    tr, te = K.window(D, i); _, v = K.split(D, tr); z = [np.load(f"preds/{name}_w{i}_s{s}.npz") for s in seeds]
    return D.lpk[v] + np.mean([a["fv"] for a in z], 0), D.lpk[te] + np.mean([a[key] for a in z], 0), v, te


def prob(D, name, i, seeds, key="f"):
    sv, se, v, te = scores(D, name, i, seeds, key); a = K.temperature(sv, D.y[v], D.race[v]); return K.softmax(a * se, D.race[te])


if __name__ == "__main__":
    name, wins, seeds = sys.argv[1], [int(x) for x in sys.argv[2].split(",")], [int(x) for x in sys.argv[3].split(",")]; kw = dict(a.split("=", 1) for a in sys.argv[4:]); D = K.load(); print(name, wins, seeds, kw, flush=True)
    for i in wins: go(D, name, i, seeds, kw)
    if os.environ.get("LAB_NOCMP"): raise SystemExit(0)
    P = {i: prob(D, name, i, seeds) for i in wins}
    if os.environ.get("LAB_NOCMP"): raise SystemExit(0)
    if len(seeds) == 5: K.compare(D, P, name, note=json.dumps(kw))
    if name != "ctl" and all(os.path.exists(f"preds/ctl_w{i}_s{s}.npz") for i in wins for s in seeds): K.compare(D, P, name + " 対 同じseedの対照", ref={i: prob(D, "ctl", i, seeds) for i in wins}, note=json.dumps(kw))
