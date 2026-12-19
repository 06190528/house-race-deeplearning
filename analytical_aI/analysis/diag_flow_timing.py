"""馬単の投票率の信号を、買える時点の情報だけで作り直した対数損失の増分(prereg_flow_timing.md)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_flow_timing [--reparse] > memos/logs/diag_flow_timing.txt
中間: data/cache/multi_flow_timing_umatan.pkl(race_id,horse_number,sA,sB,sC。--reparse で作り直し。生JSONの全走査で数分)
"""
import argparse, glob, json, os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis import diag_flow_ll as L
from analytical_aI.analysis.diag_multi_flow_revalidate import CUT, root
CACHE = os.path.join(root, "data/cache/multi_flow_timing_umatan.pkl")


def parse():
    rows = []
    for p in sorted(glob.glob(os.path.join(M.RAW, "*.json"))):
        try: d = json.load(open(p, encoding="utf-8"))
        except ValueError: continue
        for r in (d.get("nar_info") or {}).get("race_info") or []:
            rid = (r.get("link_info") or {}).get("netkeiba"); post = M.mins((r.get("race_info") or {}).get("race_time"))
            labs = ((r.get("odds_info") or {}).get("time_odds_times") or {}).get("umatan") or []
            if not rid or post is None or not labs or labs[0] != "最終": continue
            clock = [(i, post - M.mins(l)) for i, l in enumerate(labs) if M.mins(l) is not None and l != "最終"]; clock = [(i, mb) for i, mb in clock if mb >= 0]
            if len(clock) < 3: continue
            pick = lambda k: next((i for i, mb in clock if mb >= k), None)
            i_last, i3, i5, i10 = clock[0][0], pick(3), pick(5), pick(10)
            if None in (i3, i5, i10): continue
            for hn, h in (r.get("horse_info") or {}).items():
                v = (h.get("time_vote_rates") or {}).get("umatan") or []
                if len(v) != len(labs) or min(v[i_last], v[i3], v[i5], v[i10]) <= 0: continue
                rows.append((str(rid), int(hn), np.log(v[i5] / v[i10]), np.log(v[i3] / v[i5]), np.log(v[i_last] / v[i5])))
    d = pd.DataFrame(rows, columns=["race_id", "horse_number", "sA", "sB", "sC"])
    for c in ("sA", "sB", "sC"): d[c] = d[c] - d.groupby("race_id")[c].transform("mean")
    d.to_pickle(CACHE); return d


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--reparse", action="store_true"); a = ap.parse_args()
    f = parse() if (a.reparse or not os.path.exists(CACHE)) else pd.read_pickle(CACHE)
    b = L.build_base_only(); d = b.merge(f, on=["race_id", "horse_number"], how="left")
    ok = d.groupby("race_id").apply(lambda g: g[["sA", "sB", "sC"]].notna().all().all() and g.win.sum() == 1, include_groups=False)
    print(f"完全なレースの割合 {ok.mean()*100:.1f}%"); d = d[d.race_id.isin(ok[ok].index)].sort_values(["race_id", "horse_number"]).reset_index(drop=True)
    tr, ev = d[d.date < CUT], d[d.date >= CUT]; print(f"学習 レース{tr.race_id.nunique()} 評価 レース{ev.race_id.nunique()}")
    models = {"M0": [], "MA": ["sA"], "MB": ["sB"], "MC": ["sC"], "MAC": ["sA", "sC"]}; th = {k: L.fit(tr, c) for k, c in models.items()}; out = {}
    for k, c in models.items():
        print(f"  {k}: γ={th[k][0]:.4f}" + "".join(f" β{x}={v:+.4f}" for x, v in zip(c, th[k][1:]))); X, inv, win, kk = L.prep(ev, c); out[k] = L.race_ll(th[k], X, inv, win, kk)
    for lab, x, y in (("T1 MA−M0", "MA", "M0"), ("T2 MB−M0", "MB", "M0"), ("記述 MC−M0(再現)", "MC", "M0"), ("記述 MAC−MA(最後の約5分の上乗せ)", "MAC", "MA")):
        m, q = L.boot(out[x] - out[y]); beta = th[x][1] if len(models[x]) else 0
        print(f"{lab}: ΔLL {m*1e4:+.2f}e-4/レース 95%CI [{q[1]*1e4:+.2f},{q[2]*1e4:+.2f}] 99%CI [{q[0]*1e4:+.2f},{q[3]*1e4:+.2f}]" + (f"  → {'成立' if q[0] > 0 and beta > 0 else '不成立'}" if lab[0] == "T" else ""))
    races = np.unique(ev.race_id.values); first = pd.to_datetime(ev.groupby("race_id").date.first().reindex(races).values)
    per = pd.Series([f"{x.year}H{1 if x.month <= 6 else 2}" for x in first])
    print("\n半年ごと ΔLL(e-4/レース): 期間 MA MB MC")
    for p in sorted(per.unique()):
        s = (per == p).values; print(f"  {p}: " + " ".join(f"{(out[k] - out['M0'])[s].mean()*1e4:+.1f}" for k in ("MA", "MB", "MC")) + f" (n={s.sum()})")


if __name__ == "__main__":
    main()
