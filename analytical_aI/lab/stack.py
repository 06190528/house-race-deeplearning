"""保存済みの予測を、検証10%で決めた重みで合成する。学習なし。
使い方: python stack.py <出力名> <窓,窓> <名前[:seed-seed-..]+名前+..> [対照: b2(保存済みB2) | 名前[:seeds]]
  npz が preds/<名前>_w<窓>.npz(seed なし。nn 系)のものは :seed を書かない。
  score = a*市場log確率 + Σ b_k * 名前kの出力。係数は検証行の勝ち馬 log尤度の最尤(弱いL2、中心は均等割り)。
"""
import sys, numpy as np, labkit as K, train as T
from scipy.optimize import minimize


def parts(D, spec, i):
    tr, te = K.window(D, i); _, v = K.split(D, tr)
    if ":" in spec:
        n, s = spec.split(":"); z = [np.load(f"preds/{n}_w{i}_s{x}.npz") for x in s.split("-")]; return np.mean([a["fv"] for a in z], 0), np.mean([a["f"] for a in z], 0), v, te
    a = np.load(f"preds/{spec}_w{i}.npz"); return a["fv"], a["f"], v, te


def fit(D, names, i, lam=2e-4):
    z = [parts(D, n, i) for n in names]; v, te = z[0][2], z[0][3]
    V = np.c_[D.lpk[v], np.array([a[0] for a in z]).T]; E = np.c_[D.lpk[te], np.array([a[1] for a in z]).T]
    c0 = np.r_[1., np.full(len(names), 1 / len(names))]; y, r = D.y[v], D.race[v]
    w = minimize(lambda c: K.nll(K.softmax(V @ c, r), y, r) + lam * ((c - c0) ** 2).sum(), c0, method="BFGS", options=dict(gtol=1e-6)).x
    return w, K.softmax(E @ w, D.race[te])


if __name__ == "__main__":
    out, wins, names = sys.argv[1], [int(x) for x in sys.argv[2].split(",")], sys.argv[3].split("+"); ref = sys.argv[4] if len(sys.argv) > 4 else "b2"
    D = K.load(); P = {}
    for i in wins: w, P[i] = fit(D, names, i); print("窓", i, "係数(市場,", *names, ")", w.round(3), flush=True)
    R = None if ref == "b2" else {i: fit(D, ref.split("+"), i)[1] for i in wins}
    K.compare(D, P, out, ref=R, note="合成 " + "+".join(names) + " 対 " + ref)
