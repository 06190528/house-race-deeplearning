"""取っておいた期間(2025-10-19〜2026-11-30)で、nar_v7 の列(B2)と基準を1回だけ比べる。登録 memos/prereg_final_b2.md。Windowsの work_dnf。
使い方: python -m analytical_aI.analysis.run_final_b2 --verify   (選定用の窓3・seed100 で既知の +0.00705 が出るか。最終期間は読まない)
        python -m analytical_aI.analysis.run_final_b2            (本番。runs/nar_final_b2/result.json があれば実行しない。途中で落ちたら再実行で再開)
"""
import argparse, json, os, sys, time
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T, eval_v2 as E, eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import winner_logp
from analytical_aI.analysis.freeze_nar_v5 import SPEC

OUT = os.path.join(T.root, "runs/nar_final_b2")
FINAL = [("2025-10-19", "2026-05-14"), ("2026-05-14", "2026-12-01")]


def one(d, feats, name, seed, s, e):
    f = os.path.join(OUT, f"{name}_s{seed}_{s}.pkl")
    if not os.path.exists(f):
        t = time.time(); tr = d[d["date"] < pd.Timestamp(s)]; te = d[(d["date"] >= pd.Timestamp(s)) & (d["date"] < pd.Timestamp(e))]
        assert tr["date"].max() < pd.Timestamp(s)
        P.fit_predict(tr, te, feats, [seed + j for j in range(5)], 3, "odds_pre").to_pickle(f + ".tmp"); os.replace(f + ".tmp", f)
        print(f"  {name} s{seed} {s} 学習{len(tr)} 評価{len(te)} {time.time() - t:.0f}s", flush=True)
    return pd.read_pickle(f)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--verify", action="store_true"); a = ap.parse_args()
    os.environ["EVAL_HP_JSON"] = "{}"; os.makedirs(OUT, exist_ok=True)
    if not a.verify and os.path.exists(os.path.join(OUT, "result.json")): sys.exit("result.json がある。この期間は使用済みなので再実行しない。")
    v = json.load(open(os.path.join(T.root, "models/nar_v7/meta.json"), encoding="utf-8"))["variants"]["b2"]
    tm = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); fc = T.feats_of(v["spec"], tm, d); fb = T.feats_of(SPEC["b1roc"], tm, d)
    assert fc == v["features"] and tm["id"] == "0a8825ae", "固定した版と列か表が違う"
    if a.verify:
        s, e = T.WINS[3]; b = winner_logp(one(d, fb, "v_base", 100, s, e)); c = winner_logp(one(d, fc, "v_b2", 100, s, e)); assert b.index.equals(c.index)
        print(f"検証 窓3 seed100 差 {(c - b).mean():+.5f} (選定時 +0.00705) レース {len(b)}"); return
    res = {}
    for seed in (100, 200):
        for nm, f in (("base", fb), ("b2", fc)):
            res[nm, seed] = pd.concat([one(d, f, nm, seed, s, e) for s, e in FINAL], ignore_index=True)
    diffs = {}
    for seed in (100, 200):
        b, c = winner_logp(res["base", seed]), winner_logp(res["b2", seed]); assert b.index.equals(c.index); diffs[seed] = c - b
    assert diffs[100].index.equals(diffs[200].index)
    x = ((diffs[100] + diffs[200]) / 2).values; bs = E._boot_means(x, np.random.default_rng(7))
    m, lo, hi = float(x.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
    verdict = "確認できた" if m >= 0.0005 and lo > 0 else "否定的" if m <= 0 else "判断つかず"
    out = {"races": len(x), "mean": m, "lo99": lo, "hi99": hi, "se": float(x.std() / len(x) ** .5), "verdict": verdict, "by_seed": {s: float(q.mean()) for s, q in diffs.items()}}
    dt = res["base", 100].drop_duplicates("race_id").set_index("race_id").date.reindex(diffs[100].index)
    out["by_window"] = [float(x[((dt >= s) & (dt < e)).values].mean()) for s, e in FINAL]
    rng = np.random.default_rng(5); extra = []
    for (nm, seed), r in res.items():
        w = r[r.win].drop_duplicates("race_id").set_index("race_id"); vm = (winner_logp(r) - np.log(w.pk_used)).dropna().values
        codes = pd.factorize(r.race_id)[0]; k = codes.max() + 1; bet = ((r.pm * r.o_used) > 1.1) & (r.pm > 0.03); st = bet.values * 1.0; rt = st * r.o_final.values * r.win.values
        sa = np.bincount(codes, st, k); ra = np.bincount(codes, rt, k); ix = rng.integers(0, k, (2000, k)); q = ra[ix].sum(1) / sa[ix].sum(1) * 100
        extra.append({"model": nm, "seed": seed, "vs_market": float(vm.mean()), "roi_ev11": float(rt.sum() / st.sum() * 100), "roi_ci95": [float(np.quantile(q, .025)), float(np.quantile(q, .975))], "bets": int(st.sum())})
    out["reference"] = extra
    json.dump(out, open(os.path.join(OUT, "result.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
