"""JRA T-0 の最終確認(1回だけ)。規則は memos/prereg_jra_final.md。学習は 2025-10-19 より前、評価は 2025-10-19〜2026-11-30。
使い方: python -m analytical_aI.analysis.eval_jra_final    出力: runs/jra_final/<表のID>/(選定用の予測とは別の場所)。result.json があれば、再実行せずに終了する。
"""
import json, os, sys
os.environ["EVAL_HP_JSON"] = json.dumps({"num_leaves": 31, "min_child_samples": 1000})
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.build_jra_t0 import META, TABLE
from analytical_aI.analysis.eval_nar_screen import winner_logp
from analytical_aI.analysis.report_nar_roi import stat

S, E_ = pd.Timestamp("2025-10-19"), pd.Timestamp("2026-12-01"); SPEC = {"P": "P", "P+R": "P+R", "P+R+O": "P+R+O"}


def main():
    meta = json.load(open(META)); out = os.path.join(T.root, "runs/jra_final", meta["id"]); os.makedirs(out, exist_ok=True); res = os.path.join(out, "result.json")
    if os.path.exists(res): sys.exit("最終確認は実施済み。再実行しない: " + res)
    d = pd.read_pickle(TABLE); assert len(d) == meta["rows"]
    ts = json.load(open(os.path.join(T.root, "data/keibaodds_timeseries.json"))); te = d[(d.date >= S) & (d.date < E_)]
    last = {i: [l["min_before"] for l in ts[i]["labels"]["tanpuku"] if l["kind"] == "clock"][-1] for i in te.race_id.unique()}
    one = (te.label == 3).groupby(te.race_id).sum(); keep = {i for i in last if last[i] > 0 and one[i] == 1}; print("レース", len(last), "除外後", len(keep), te.date.min().date(), te.date.max().date(), "学習", d[d.date < S].race_id.nunique(), flush=True)
    r = {k: P.fit_predict(d[d.date < S], te[te.race_id.isin(keep)], T.feats_of(s, meta, d), [100 + i for i in range(5)], 5, "odds_pre") for k, s in SPEC.items()}
    for k, x in r.items(): x.to_pickle(os.path.join(out, k.replace("+", "_") + ".pkl"))
    w = {k: winner_logp(x) for k, x in r.items()}; z = r["P+R+O"]; mk = np.log(z[z.win].set_index("race_id").pk_used); iv = 1 / z.o_final; mf = np.log((iv / iv.groupby(z.race_id).transform("sum"))[z.win].set_axis(z.race_id[z.win])); R = {}
    for nm, x in (("主 P+R+O−市場(T-0)", w["P+R+O"] - mk), ("副 束O", w["P+R+O"] - w["P+R"]), ("参考 束R", w["P+R"] - w["P"]), ("参考 P+R+O−確定オッズ", w["P+R+O"] - mf), ("参考 市場(T-0)−確定オッズ", mk - mf)):
        assert len(x) == len(keep) and x.notna().all(); b = E._boot_means(x.values, np.random.default_rng(7)); R[nm] = [float(x.mean()), float(np.quantile(b, .005)), float(np.quantile(b, .995))]
        print(f"{nm:<24} {x.mean():+.5f} SE {x.std()/len(x)**.5:.5f} 99%CI[{R[nm][1]:+.5f},{R[nm][2]:+.5f}]", "確認" if R[nm][1] > 0 and nm[0] in "主副" else "")
    rng = np.random.default_rng(7); z["win"] = z.win.astype(int); ix = lambda s: z.index.isin(s).astype(float); R["roi"] = {}
    for nm, m in (("1番人気", ix(z.groupby("race_id").o_used.idxmin())), ("予測1位", ix(z.groupby("race_id").pm.idxmax())), ("5%以上かつEV1.1以上", ((z.pm >= .05) & (z.pm * z.o_used >= 1.1)).astype(float).values)):
        R["roi"][nm] = stat(z, m, rng); print(nm, R["roi"][nm])
    json.dump(R, open(res, "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
