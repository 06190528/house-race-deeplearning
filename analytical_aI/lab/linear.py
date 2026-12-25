"""線形の条件付きロジット(score = a*lpk + Z.b、レース内softmax、勝ち馬NLL、L2、L-BFGS)。Windows の work_lab で動かす。
使い方: python linear.py <窓,窓,...>      (Macからは lab.sh run linear.py <ログ名> 0,3)
入力: D.X の208列。数値は学習側90%(t)だけで裾(0.5/99.5%)を丸め、レース内平均との差を差の標準偏差で割る(NaNは0)。
      欠損率2%以上の列は欠損の印(同一の印は1本)。文字の列は水準30以下だけ one-hot。レース内で一定の列は線形から落とす(prep の R に入れ、nn.py が使う)。
L2 は LAMS の3通りを検証(学習末尾10%)の NLL で選ぶ。
出力: preds/lin_w<窓>.npz (f=test行, fv=検証行。lpk を含まない残差 = (a-1)*lpk + Z.b)、a, lam, b。results.jsonl に単体の比較(対市場・対B2)。
"""
import os, sys, time
import numpy as np
from scipy.optimize import minimize
import labkit as K
LAMS = [0.05, 0.01, 0.002]


def prep(D, i):
    """idx = t, v, te の順。Z=レース内で変わる列(float32)、R=レース内で一定の列"""
    tr, te = K.window(D, i); t, v = K.split(D, tr); idx = np.r_[t, v, te]; nt = len(t); race = D.race[idx]
    r = np.r_[0, np.cumsum(race[1:] != race[:-1])]; cnt = np.bincount(r); X = np.asarray(D.X[idx])
    Z = np.empty((len(idx), 480), "float32"); names = []; R = []; seen = set(); k = 0

    def dev(x, ok):
        s = np.bincount(r, np.where(ok, x, 0)); n = np.bincount(r, ok); return np.where(ok, x - (s / np.maximum(n, 1))[r], 0.)

    def add(x, ok, name):
        nonlocal k
        xt = x[:nt][ok[:nt]]; sx = xt.std()
        if not sx > 0: return
        d = dev(x, ok); sd = d[:nt][ok[:nt]].std()
        if sd > 1e-6 * sx: Z[:, k] = np.clip(d / sd, -10, 10); names.append(name); k += 1
        else: R.append(np.where(ok, np.clip((x - xt.mean()) / sx, -10, 10), 0).astype("float32"))

    for j, c in enumerate(D.feats):
        x = X[:, j].astype(float); ok = np.isfinite(x)
        if c in D.maps:
            if len(D.maps[c]) <= 30:
                for l in range(len(D.maps[c])):
                    h = (x == l).astype(float)
                    if h[:nt].mean() > 0.001: add(h, np.ones(len(x), bool), f"{c}={l}")
            continue
        if ok[:nt].sum() > 100:
            lo, hi = np.quantile(x[:nt][ok[:nt]], [.005, .995]); add(np.clip(x, lo, hi), ok, c)
        if 1 - ok[:nt].mean() >= 0.02:
            m = ~ok; key = hash(np.packbits(m[:nt]).tobytes())
            if key not in seen: seen.add(key); add(m.astype(float), np.ones(len(x), bool), c + ":欠損")
    del X
    y = D.y[idx].astype(float); one = (np.bincount(r, y) == 1)[r]
    return dict(t=t, v=v, te=te, idx=idx, nt=nt, nv=len(v), r=r, cnt=cnt, Z=Z[:, :k], names=names, R=np.array(R, "float32").T, y=y, one=one, lpk=D.lpk[idx])


def fit(P, D, i):
    nt, nv = P["nt"], P["nv"]; Z = P["Z"]; lpk = P["lpk"]; y = P["y"]
    Zt = Z[:nt]; rt = P["r"][:nt]; st = np.flatnonzero(np.r_[True, rt[1:] != rt[:-1]]); sz = np.diff(np.r_[st, nt])
    w = (y[:nt] > 0) & P["one"][:nt]; use = P["one"][:nt].astype(float); n = w.sum(); yt = np.where(w, 1., 0.)

    def f(x, lam):
        a = x[0]; b = x[1:].astype("float32"); s = a * lpk[:nt] + (Zt @ b)
        s = s - np.repeat(np.maximum.reduceat(s, st), sz); e = np.exp(s); z = np.add.reduceat(e, st); p = e / np.repeat(z, sz)
        loss = -(s[w] - np.log(np.repeat(z, sz)[w])).sum() / n + lam / 2 * (x[1:] ** 2).sum()
        g = (p * use - yt) / n
        return loss, np.r_[g @ lpk[:nt], (Zt.T @ g.astype("float32")).astype(float) + lam * x[1:]]

    rv = D.race[P["v"]]; yv = D.y[P["v"]]; x = np.r_[1., np.zeros(Z.shape[1])]; best = None; t0 = time.time()
    for lam in LAMS:
        o = minimize(f, x, args=(lam,), jac=True, method="L-BFGS-B", options=dict(maxiter=300, ftol=1e-8, maxcor=20)); x = o.x
        s = x[0] * lpk[nt:nt + nv] + Z[nt:nt + nv] @ x[1:].astype("float32"); nv_ = K.nll(K.softmax(s, rv), yv, rv)
        print(f"  w{i} lam {lam} a {x[0]:.4f} |b| {np.linalg.norm(x[1:]):.3f} it {o.nit} 検証 {nv_:.5f} 市場 {K.nll(K.softmax(lpk[nt:nt + nv], rv), yv, rv):.5f} {time.time() - t0:.0f}s", flush=True)
        if best is None or nv_ < best[0]: best = (nv_, lam, x.copy())
    return best


def report(D, name, wins, note=""):
    mk = {}; P = {}
    for i in wins:
        tr, te = K.window(D, i); _, v = K.split(D, tr); z = np.load(f"preds/{name}_w{i}.npz"); a = K.temperature(D.lpk[v] + z["fv"], D.y[v], D.race[v])
        P[i] = K.softmax(a * (D.lpk[te] + z["f"]), D.race[te]); mk[i] = np.exp(D.lpk[te])
    K.compare(D, P, name + " 単体 対市場", ref=mk, note=note); K.compare(D, P, name + " 単体 対B2", note=note)


if __name__ == "__main__":
    wins = [int(x) for x in sys.argv[1].split(",")]; D = K.load(); os.makedirs("preds", exist_ok=True)
    for i in wins:
        path = f"preds/lin_w{i}.npz"
        if os.path.exists(path): continue
        P = prep(D, i); nt, nv = P["nt"], P["nv"]; print(f"w{i} t {nt} v {nv} te {len(P['te'])} 列 {len(P['names'])} 一定列 {P['R'].shape[1]}", flush=True)
        _, lam, x = fit(P, D, i); s = (x[0] - 1) * P["lpk"][nt:] + P["Z"][nt:] @ x[1:].astype("float32")
        np.savez_compressed(path, f=s[nv:].astype("float32"), fv=s[:nv].astype("float32"), a=x[0], lam=lam, b=x[1:], names=np.array(P["names"]))
        o = np.argsort(-np.abs(x[1:]))[:12]; print("  選択 lam", lam, "大きい係数", [(P["names"][j], round(float(x[1:][j]), 3)) for j in o], flush=True)
        del P
        report(D, "lin", [i], "窓ごと")
    if len(wins) > 1 or all(os.path.exists(f"preds/lin_w{i}.npz") for i in range(4)):
        report(D, "lin", [i for i in range(4) if os.path.exists(f"preds/lin_w{i}.npz")], "まとめ")
