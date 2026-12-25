"""推奨構成(mtbr+nnbr+softR+pl)と比較相手の B2 を、2026-11-30 までの全レースで学習し直して保存する(Windows の work_lab)。
使い方: python freeze.py train trees|soft|nn   学習して fz/ に保存(3つに分けて並行できる)
        python freeze.py finish              検証(学習末尾10%)で合成の重みを決め、fz/meta.json を書く
        python freeze.py check               保存したモデルだけで、検証の最後の200レースを「新しい行」として予測し直し、学習時の値と比べる
予測: predict(X_new, lpk_new, race_new, extra) — 列の並びと文字の列の番号は meta.pkl の feats / maps に合わせること。
NN の前処理(丸め・標準化)は学習側の行だけから毎回同じ値が出るので、保存せずに作り直す。
"""
import hashlib, json, os, sys, time
import numpy as np, lightgbm as lgb
import labkit as K, train as T, nn as N

FZ = "fz"; W = 9   # 固定用の窓の番号(学習=全部、評価=検証と同じ行)
TREES = {"b2": ("100,101,102,103,104", {}), "mtbr": ("100,101,102,103,104", {"add": "mt,brg"}), "mtbrpl": ("100,101", {"add": "mt,brg", "obj": "pl"}),
         "mtbrsoftR": ("100,101", {"add": "mt,brg", "obj": "soft", "alpha": "1.0", "rounds": "4000"})}
STACK = ["mtbr", "nnbr", "mtbrsoftR", "mtbrpl"]; NNADD = ["mt", "brg"]


def final_window():
    def window(D, i):
        tr = np.arange(len(D.y)); return tr, K.split(D, tr)[1]
    K.window = window


def with_extra(D, X, extra):
    D.X = np.concatenate([np.asarray(X)] + extra, 1).astype("float32"); D.feats = list(D.feats)[:208] + [f"x{j}" for j in range(D.X.shape[1] - 208)]; return D


def train(part):
    final_window(); D = K.load(); os.makedirs(FZ, exist_ok=True)
    if part == "nn":
        D = with_extra(D, D.X, [np.load(n + ".npy") for n in NNADD]); N.gradcheck(); P, A = N.build(D, W); fv = []
        for s in N.SEEDS:
            fv.append(N.train_one(D, P, A, s, W)[P["nv"]:]); np.savez_compressed(f"{FZ}/nnbr_s{s}.npz", *N.LAST)
        np.save(f"{FZ}/nnbr_fv.npy", np.mean(fv, 0)); return
    for name in (["mtbrsoftR"] if part == "soft" else ["b2", "mtbr", "mtbrpl"]):
        seeds, kw = TREES[name]; T.go(D, "fz_" + name, W, [int(s) for s in seeds.split(",")], dict(kw, save=FZ))


def valrows():
    final_window(); D = K.load(); tr, v = K.window(D, W); return D, v


def fv_of(name):
    if name == "nnbr": return np.load(f"{FZ}/nnbr_fv.npy")
    return np.mean([np.load(f"preds/fz_{name}_w{W}_s{s}.npz")["fv"] for s in TREES[name][0].split(",")], 0)


def sha(p): return hashlib.sha256(open(p, "rb").read()).hexdigest()


def finish():
    from scipy.optimize import minimize
    D, v = valrows(); y, r, lpk = D.y[v], D.race[v], D.lpk[v]
    out = {}
    for key, names in (("main", STACK), ("b2", ["b2"])):
        V = np.c_[lpk, np.array([fv_of(n) for n in names]).T]; c0 = np.r_[1., np.full(len(names), 1 / len(names))]
        w = minimize(lambda c: K.nll(K.softmax(V @ c, r), y, r) + 2e-4 * ((c - c0) ** 2).sum(), c0, method="BFGS", options=dict(gtol=1e-6)).x
        out[key] = dict(names=names, w=w.tolist(), val_nll=K.nll(K.softmax(V @ w, r), y, r), market_nll=K.nll(K.softmax(lpk, r), y, r))
        print(key, names, "重み", w.round(3), "検証NLL", out[key]["val_nll"], "市場", out[key]["market_nll"])
    files = {f: sha(os.path.join(FZ, f)) for f in sorted(os.listdir(FZ)) if f.endswith((".txt", ".npz"))}
    d = D.date; meta = dict(frozen_on=time.strftime("%F"), train_rows=len(D.y), train_races=int(D.race.max() + 1), train_date_min=str(d.min())[:10], train_date_max=str(d.max())[:10],
                            val_date_min=str(d[v].min())[:10], stack=out, seeds={n: s for n, (s, _) in TREES.items()}, nn_seeds=N.SEEDS, extra=NNADD, files=files,
                            npy={n: sha(n + ".npy") for n in ["X"] + NNADD})
    json.dump(meta, open(f"{FZ}/meta.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1); print("保存 fz/meta.json ファイル", len(files), meta["train_races"], "レース", meta["train_date_min"], "〜", meta["train_date_max"])


def predict(X_new, lpk_new, race_new, extra):
    """新しい行の (合成の確率, B2 の確率)。extra = {"mt": 行×6, "brg": 行×20}。race_new は行の並びと同じレース番号(同じレースは連続)"""
    meta = json.load(open(f"{FZ}/meta.json", encoding="utf-8"))
    E = np.concatenate([extra[n] for n in NNADD], 1).astype("float32"); Xfull = np.concatenate([np.asarray(X_new, "float32"), E], 1)
    f = {}
    for n, (seeds, kw) in TREES.items():
        x = Xfull if kw.get("add") else np.asarray(X_new, "float32")
        f[n] = np.mean([lgb.Booster(model_file=f"{FZ}/fz_{n}_s{s}.txt").predict(x) for s in seeds.split(",")], 0)
    D = K.load(); n0 = len(D.y); D = with_extra(D, D.X, [np.load(n + ".npy") for n in NNADD])
    D.X = np.concatenate([D.X, Xfull]); D.lpk = np.r_[D.lpk, lpk_new]; D.y = np.r_[D.y, np.zeros(len(lpk_new), D.y.dtype)]; D.race = np.r_[D.race, race_new - race_new.min() + D.race.max() + 1]; D.date = np.r_[D.date, np.repeat(D.date[-1:], len(lpk_new))]
    old = K.window
    K.window = lambda D_, i: (np.arange(n0), np.arange(n0, len(D_.y)))
    P, A = N.build(D, W); K.window = old; nv = P["nv"]; new = A[P["nt"] + nv:]; z = []
    for s in N.SEEDS:
        w = np.load(f"{FZ}/nnbr_s{s}.npz"); z.append(N.predict([w[f"arr_{k}"] for k in range(len(w.files))], new))
    f["nnbr"] = np.mean(z, 0); out = []
    for key in ("main", "b2"):
        st = meta["stack"][key]; s = st["w"][0] * lpk_new + sum(c * f[n] for c, n in zip(st["w"][1:], st["names"])); out.append(K.softmax(s, race_new))
    return out


def check():
    D, v = valrows(); meta = json.load(open(f"{FZ}/meta.json", encoding="utf-8"))
    for n, h in meta["files"].items(): assert sha(os.path.join(FZ, n)) == h, n + " が変わっている"
    races = np.unique(D.race[v])[-200:]; k = np.isin(D.race[v], races); idx = v[k]
    ex = {n: np.load(n + ".npy")[idx] for n in NNADD}; p, q = predict(np.asarray(D.X[idx]), D.lpk[idx], D.race[idx], ex)
    for key, got in (("main", p), ("b2", q)):
        st = meta["stack"][key]; s = st["w"][0] * D.lpk[idx] + sum(c * fv_of(n)[k] for c, n in zip(st["w"][1:], st["names"])); want = K.softmax(s, D.race[idx])
        print(key, "保存モデルからの予測と学習時の値の最大差", float(np.abs(got - want).max()), "行", len(idx))


if __name__ == "__main__":
    {"train": lambda: train(sys.argv[2]), "finish": finish, "check": check}[sys.argv[1]]()
