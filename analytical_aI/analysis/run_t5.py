"""表示5分以上前のオッズを土台に、基準と B2 を測る。登録 memos/prereg_t5.md
使い方(Windows の work_t5。先に build_t5): python -m analytical_aI.analysis.run_t5
予測は runs/nar_t5/ に残し、再実行で再開する。結果は全部終わってから runs/nar_t5/result.json と画面に出す。
T-0 の比較相手は ../work_dnf/runs の保存済み予測(選定用は nar_t0/0a8825ae、後半は nar_final_b2)を同じレースに絞る。
"""
import glob, json, os, time
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T, eval_v2 as E, eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import winner_logp
from analytical_aI.analysis.freeze_nar_v5 import SPEC
from analytical_aI.analysis.run_final_b2 import FINAL

OUT = os.path.join(T.root, "runs/nar_t5"); SRC = os.path.join(T.root, "..", "work_dnf", "runs")


def one(d, feats, name, seed, s, e):
    f = os.path.join(OUT, f"{name}_s{seed}_{s}.pkl")
    if not os.path.exists(f):
        t = time.time(); tr = d[d["date"] < pd.Timestamp(s)]; te = d[(d["date"] >= pd.Timestamp(s)) & (d["date"] < pd.Timestamp(e))]
        P.fit_predict(tr, te, feats, [seed + j for j in range(5)], 3, "odds_pre").to_pickle(f + ".tmp"); os.replace(f + ".tmp", f)
        print(f"  {name} s{seed} {s} 学習{len(tr)} 評価{len(te)} {time.time() - t:.0f}s", flush=True)
    return pd.read_pickle(f)


def t0_preds(part, nm, seed):
    if part == "final":
        fs = sorted(glob.glob(os.path.join(SRC, "nar_final_b2", f"{nm}_s{seed}_*.pkl")))
    else:
        h = {"base": "900527bb6b", "b2": "04848a96cf"}[nm]
        fs = [os.path.join(SRC, "nar_t0/0a8825ae", f"s{seed}x5", f"{h}_w{i}.pkl") for i in range(4)]
    assert fs and all(os.path.exists(f) for f in fs), (part, nm, seed, fs)
    return pd.concat([pd.read_pickle(f) for f in fs], ignore_index=True)


def ci(x):
    bs = E._boot_means(x, np.random.default_rng(7))
    return [round(float(x.mean()), 5), round(float(np.quantile(bs, .005)), 5), round(float(np.quantile(bs, .995)), 5)]


def stats(R):
    """R[(組, seed)] = 予測。両seed平均の差と区間、seedごとの回収率。"""
    lp = {k: winner_logp(r) for k, r in R.items()}; idx = lp["base", 100].index
    assert all(v.index.equals(idx) for v in lp.values())
    out = {"races": len(idx), "b2_minus_base": ci(((lp["b2", 100] - lp["base", 100] + lp["b2", 200] - lp["base", 200]) / 2).values)}
    for nm in ("base", "b2"):
        for col, lab in (("pk_used", "対 土台のオッズ"), ("pk_final", "対 確定オッズ")):
            z = []
            for s in (100, 200):
                r = R[nm, s]; w = r[r.win].drop_duplicates("race_id").set_index("race_id"); z.append(lp[nm, s] - np.log(w[col]).reindex(idx))
            out[f"{nm} {lab}"] = ci(((z[0] + z[1]) / 2).values)
        for s in (100, 200):
            r = R[nm, s]; c = pd.factorize(r.race_id)[0]; k = c.max() + 1; bet = (((r.pm * r.o_used) > 1.1) & (r.pm > 0.03)).values
            st = bet * 1.0; rt = st * r.o_final.values * r.win.values; a = np.bincount(c, st, k); b = np.bincount(c, rt, k)
            ix = np.random.default_rng(5).integers(0, k, (2000, k)); q = b[ix].sum(1) / a[ix].sum(1) * 100
            out[f"{nm} 回収率 s{s}"] = {"roi": round(float(rt.sum() / st.sum() * 100), 1), "ci95": [round(float(np.quantile(q, .025)), 1), round(float(np.quantile(q, .975)), 1)],
                                      "bets": int(st.sum()), "確定÷土台の中央値": round(float(np.median(r.o_final.values[bet] / r.o_used.values[bet])), 3)}
    return out


def main():
    os.environ["EVAL_HP_JSON"] = "{}"; os.makedirs(OUT, exist_ok=True)
    v = json.load(open(os.path.join(T.root, "models/nar_v7/meta.json"), encoding="utf-8"))["variants"]["b2"]
    tm = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); fc = T.feats_of(v["spec"], tm, d); fb = T.feats_of(SPEC["b1roc"], tm, d); assert fc == v["features"]
    parts = {"selection": T.WINS, "final": FINAL}; res = {}
    for part, wins in parts.items():
        for seed in (100, 200):
            for nm, f in (("base", fb), ("b2", fc)):
                res[part, nm, seed] = pd.concat([one(d, f, nm, seed, s, e) for s, e in wins], ignore_index=True)
    out = {"table": tm["id"]}
    for part in parts:
        new = {(nm, s): res[part, nm, s] for nm in ("base", "b2") for s in (100, 200)}
        old = {k: t0_preds(part, *k) for k in new}
        common = set(winner_logp(new["base", 100]).index) & set(winner_logp(old["base", 100]).index)
        cut = lambda R: {k: r[r.race_id.isin(common)].reset_index(drop=True) for k, r in R.items()}
        out[part] = {"K=5": stats(cut(new)), "T-0(同じレース)": stats(cut(old))}
    x = out["final"]["K=5"]["b2_minus_base"]; out["verdict"] = "確認できた" if x[0] >= 0.0005 and x[1] > 0 else "否定的" if x[0] <= 0 else "判断つかず"
    json.dump(out, open(os.path.join(OUT, "result.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
