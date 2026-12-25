"""小さなニューラルネット(numpy、勝ち馬NLL、レース内softmax、score = lpk + net)。Windows の work_lab で動かす。
使い方: python nn.py <窓,窓,...>   (Macからは lab.sh run nn.py <ログ名> 0,3。先に linear.py を送ってあること)
入力: linear.prep の Z(レース内の差) + R(レース内で一定の列) + 頭数・lpkのエントロピー・lpk(レース内の差と生値)。
設定(最初に固定): 隠れ層 96,64 / ReLU / dropout 0.3 / AdamW lr 3e-4 wd 0.05 / 256レース / 1epochに4回検証、12回更新なしで終了、最大25epoch。乱数3本の残差を平均。
出力層の初期値は0(出発点は市場と一致)。起動時に合成データで数値微分の勾配確認(float64)。
出力: preds/nn_w<窓>.npz (f=test行, fv=検証行 の net 出力)。results.jsonl に単体の比較。
"""
import os, sys, time
import numpy as np
import labkit as K
import linear as L
HID = [96, 64]; DROP = 0.3; LR = 3e-4; WD = 0.05; BR = 256; SEEDS = [0, 1, 2]


def init(g, nin, dtype):
    s = [nin] + HID; P = []
    for a, b in zip(s[:-1], s[1:]): P += [(g.standard_normal((a, b)) * np.sqrt(2 / a)).astype(dtype), np.zeros(b, dtype)]
    return P + [np.zeros((s[-1], 1), dtype), np.zeros(1, dtype)]


def forward(P, x, g=None, drop=0.):
    hs = [x]; ms = []
    for l in range(len(HID)):
        h = np.maximum(hs[-1] @ P[2 * l] + P[2 * l + 1], 0)
        m = None
        if g is not None and drop:
            m = (g.random(h.shape, dtype="float32") >= drop).astype(h.dtype) / h.dtype.type(1 - drop); h = h * m
        hs.append(h); ms.append(m)
    return (hs[-1] @ P[-2] + P[-1])[:, 0], (hs, ms)


def lossgrad(P, x, lpk, y, st, g=None, drop=0.):
    out, (hs, ms) = forward(P, x, g, drop); s = lpk + out; sz = np.diff(np.r_[st, len(s)]); mx = np.repeat(np.maximum.reduceat(s, st), sz); e = np.exp(s - mx); z = np.repeat(np.add.reduceat(e, st), sz); p = e / z; n = len(st)
    loss = -((s - mx - np.log(z)) * y).sum() / n
    d = ((p - y) / n).astype(x.dtype)[:, None]; G = [None] * len(P); G[-2] = hs[-1].T @ d; G[-1] = d.sum(0); d = d @ P[-2].T
    for l in range(len(HID) - 1, -1, -1):
        d = d * (hs[l + 1] > 0)
        if ms[l] is not None: d = d * ms[l]
        G[2 * l] = hs[l].T @ d; G[2 * l + 1] = d.sum(0)
        if l: d = d @ P[2 * l].T
    return float(loss), G


def gradcheck():
    g = np.random.default_rng(1); x = g.standard_normal((30, 7)); lpk = g.standard_normal(30) * .5; st = np.arange(0, 30, 5); y = np.zeros(30); y[st + g.integers(0, 5, 6)] = 1
    P = init(g, 7, "float64"); P[-2] = g.standard_normal(P[-2].shape) * .3; _, G = lossgrad(P, x, lpk, y, st); worst = 0
    for k in range(len(P)):
        for _ in range(5):
            j = tuple(g.integers(0, n) for n in P[k].shape); o = P[k][j]; h = 1e-6
            P[k][j] = o + h; a = lossgrad(P, x, lpk, y, st)[0]; P[k][j] = o - h; b = lossgrad(P, x, lpk, y, st)[0]; P[k][j] = o
            worst = max(worst, abs((a - b) / (2 * h) - G[k][j]))
    print("勾配確認 最大の差", worst, flush=True); assert worst < 1e-6


def rows(starts, sizes):
    st = np.r_[0, np.cumsum(sizes)[:-1]]; return np.repeat(starts - st, sizes) + np.arange(sizes.sum()), st


def build(D, i):
    P = L.prep(D, i); nt = P["nt"]; r = P["r"]; cnt = P["cnt"]; lpk = P["lpk"]; p = np.exp(lpk)
    ent = np.bincount(r, -p * lpk); dv = lpk - (np.bincount(r, lpk) / cnt)[r]
    E = np.c_[cnt[r], ent[r], dv, lpk].astype("float32"); E = (E - E[:nt].mean(0)) / (E[:nt].std(0) + 1e-9)
    A = np.concatenate([P["Z"], P["R"], E.astype("float32")], 1); del P["Z"], P["R"]
    return P, A


def predict(Pm, A):
    return np.concatenate([forward(Pm, A[a:a + 20000])[0] for a in range(0, len(A), 20000)])


def train_one(D, P, A, seed, i):
    g = np.random.default_rng(seed); nt, nv = P["nt"], P["nv"]; r = P["r"]; cnt = P["cnt"]; starts = np.r_[0, np.cumsum(cnt)[:-1]]
    y = (P["y"] * P["one"]).astype("float32"); lpk = P["lpk"].astype("float32"); races = np.unique(r[:nt][P["one"][:nt]])
    Pm = init(g, A.shape[1], "float32"); M = [np.zeros_like(a) for a in Pm]; V = [np.zeros_like(a) for a in Pm]; rv = D.race[P["v"]]; yv = D.y[P["v"]]
    Av = A[nt:nt + nv]; lv = P["lpk"][nt:nt + nv]; mk = K.nll(K.softmax(lv, rv), yv, rv); best = (K.nll(K.softmax(lv + predict(Pm, Av), rv), yv, rv), [a.copy() for a in Pm], 0.); assert abs(best[0] - mk) < 1e-6
    nb = len(races) // BR; every = max(nb // 4, 1); step = 0; bad = 0; t0 = time.time()
    for ep in range(25):
        o = g.permutation(races)
        for b in range(nb):
            rr = np.sort(o[b * BR:(b + 1) * BR]); idx, st = rows(starts[rr], cnt[rr]); step += 1
            _, G = lossgrad(Pm, A[idx], lpk[idx], y[idx], st, g, DROP)
            for k in range(len(Pm)):
                M[k] *= 0.9; M[k] += 0.1 * G[k]; V[k] *= 0.99; V[k] += 0.01 * G[k] * G[k]
                if Pm[k].ndim == 2: Pm[k] *= np.float32(1 - LR * WD)
                Pm[k] -= np.float32(LR * np.sqrt(1 - 0.99 ** step) / (1 - 0.9 ** step)) * M[k] / (np.sqrt(V[k]) + np.float32(1e-8 * np.sqrt(1 - 0.99 ** step)))
            if (b + 1) % every == 0:
                nl = K.nll(K.softmax(lv + predict(Pm, Av), rv), yv, rv)
                if nl < best[0] - 1e-5: best = (nl, [a.copy() for a in Pm], ep + (b + 1) / nb); bad = 0
                else: bad += 1
                if bad >= 12: break
        print(f"    s{seed} ep{ep} 最良 {best[0]:.5f}(ep {best[2]:.2f}) 市場 {mk:.5f} {time.time() - t0:.0f}s", flush=True)
        if bad >= 12: break
    print(f"  w{i} s{seed} 検証 {best[0]:.5f} ep {best[2]:.2f}", flush=True)
    global LAST; LAST = best[1]   # 固定用(freeze.py が保存する)
    return predict(best[1], A[nt:])


if __name__ == "__main__":
    wins = [int(x) for x in sys.argv[1].split(",")]; gradcheck(); D = K.load(); os.makedirs("preds", exist_ok=True)
    for i in wins:
        path = f"preds/nn_w{i}.npz"
        if os.path.exists(path): continue
        P, A = build(D, i); print(f"w{i} t {P['nt']} v {P['nv']} te {len(P['te'])} 入力 {A.shape[1]}", flush=True)
        s = np.mean([train_one(D, P, A, sd, i) for sd in SEEDS], 0); nv = P["nv"]
        np.savez_compressed(path, f=s[nv:].astype("float32"), fv=s[:nv].astype("float32")); del P, A
        L.report(D, "nn", [i], "窓ごと")
    L.report(D, "nn", [i for i in range(4) if os.path.exists(f"preds/nn_w{i}.npz")], "まとめ")
