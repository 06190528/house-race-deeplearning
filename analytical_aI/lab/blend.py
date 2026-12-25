"""LightGBM(対照 ctl、5 seed)と別種モデルの合成。重みは検証10%だけで決め test に当てる。Windows の work_lab で動かす。
使い方: python blend.py <名前[+名前...][,...]> <窓,窓,...>   例: python blend.py lin,nn,lin+nn 0,3
前提: preds/ctl_w<窓>_s100..104.npz と preds/<名前>_w<窓>.npz。
出力(results.jsonl): 対 ctl(温度調整)、対 B2(5本平均)、参考=B2の10本平均に同じ重みで足した時の差。画面に重みと残差の相関。
"""
import sys
import numpy as np
from scipy.optimize import minimize
import labkit as K
import train as T
SEEDS = [100, 101, 102, 103, 104]


def center(x, race):
    r = race - race.min(); return x - (np.bincount(r, x) / np.maximum(np.bincount(r), 1))[r]


def run(names, wins):
    D = K.load(); P = {}; C = {}; Q = {}; B = {}
    for i in wins:
        sv, se, v, te = T.scores(D, "ctl", i, SEEDS); rv, re = D.race[v], D.race[te]; z = [np.load(f"preds/{n}_w{i}.npz") for n in names]
        nv = [D.lpk[v] + a["fv"] for a in z]; ne = [D.lpk[te] + a["f"] for a in z]
        a0 = K.temperature(sv, D.y[v], rv); C[i] = T.prob(D, "ctl", i, SEEDS); assert np.allclose(C[i], K.softmax(a0 * se, re))
        def f(w): return K.nll(K.softmax(w[0] * sv + sum(b * s for b, s in zip(w[1:], nv)), rv), D.y[v], rv)
        x0 = np.r_[a0, np.zeros(len(names))]; o = minimize(f, x0, method="L-BFGS-B"); w = o.x
        P[i] = K.softmax(w[0] * se + sum(b * s for b, s in zip(w[1:], ne)), re)
        B[i] = (K.base(D, i, seed=100) + K.base(D, i, seed=200)) / 2; Q[i] = K.softmax(w[0] * np.log(B[i]) + sum(b * s for b, s in zip(w[1:], ne)), re)
        res = [center(se - D.lpk[te], re)] + [center(a["f"].astype(float), re) for a in z]
        print(f"w{i} 重み ctl {w[0]:.3f} " + " ".join(f"{n} {b:.3f}" for n, b in zip(names, w[1:])), f"検証 {f(x0):.5f} -> {f(w):.5f}", "残差の相関(ctl," + ",".join(names) + ")", np.round(np.corrcoef(res), 3).tolist(), flush=True)
    tag = "ctl+" + "+".join(names)
    K.compare(D, P, tag + " 対 ctl", ref=C); K.compare(D, P, tag + " 対 B2"); K.compare(D, C, "ctl 単体 対 B2"); K.compare(D, Q, "参考 B2の10本平均+" + "+".join(names) + " 対 B2の10本平均", ref=B)


if __name__ == "__main__":
    for spec in sys.argv[1].split(","):
        run(spec.split("+"), [int(x) for x in sys.argv[2].split(",")])
