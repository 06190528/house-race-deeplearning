"""馬単F2・F4の馬を1着固定で買う(事前登録 memos/prereg_umatan_combo.md)。K0=単勝、K1=h→全馬流し、K2=h1着の組のうち最後のclockのオッズが低い2点。
使い方: .venv/bin/python3 -m analytical_aI.analysis.eval_umatan_combo > memos/logs/eval_umatan_combo.txt
前提: data/cache/multi_flow_nar.pkl, multi_flow_nar_others.pkl、functions/scrape/keibaoddsRawJsonData_nar(読み取りのみ)。
"""
import os, json, glob
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
from analytical_aI.analysis.diag_multi_flow_revalidate import build_base, CUT, root

BAD = []
RAW = os.path.join(root, "functions/scrape/keibaoddsRawJsonData_nar")


def load_raw(race_ids, dates):
    """race_id -> (最後のclockの馬単オッズ dict, 馬単の払戻 {'1着-2着': prize/100})。"""
    out = {}
    for d in sorted(dates):
        p = os.path.join(RAW, f"{d}.json")
        if not os.path.exists(p): continue
        for r in json.load(open(p))["nar_info"]["race_info"]:
            rid = str(r["link_info"].get("netkeiba"))
            if rid not in race_ids: continue
            tp = r["odds_info"].get("time_pops", {}).get("umatan"); pz = r.get("prize_info", {}).get("馬連単")
            if not tp or len(tp) < 2 or not pz: continue
            if any(len(x["num"].split("-")) != 2 for x in pz): BAD.append(rid); continue  # 3頭表記(3連単の混入)は払戻の誤りとして除外
            out[rid] = (tp[1], {x["num"]: x["prize"] / 100 for x in pz})
    return out


def boot(df, cols, B=10000, seed=7):
    rng = np.random.default_rng(seed); g = df.groupby("race_id")[cols].sum(); a = g.values; k = len(g)
    base = a.sum(0); pt = base[1] / base[0] * 100, base[3] / base[2] * 100
    ds = []
    for _ in range(B):
        s = a[rng.integers(0, k, k)].sum(0); ds.append((s[1] / s[0] - s[3] / s[2]) * 100)
    lo = [np.quantile(ds, .005), np.quantile(ds, .995)]; return pt, pt[0] - pt[1], lo


def main():
    b = build_base(); f = pd.concat([pd.read_pickle(M.CACHE), pd.read_pickle(os.path.join(root, "data/cache/multi_flow_nar_others.pkl"))])
    m = b.merge(f[f.type == "umatan"][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"]); pre = m[m.date < CUT]
    m["rmax"] = m.groupby("race_id").s_mid.transform("max"); rc = pre.drop_duplicates("race_id").rmax.quantile(.75) if False else m[m.date < CUT].drop_duplicates("race_id").rmax.quantile(.75)
    c98 = pre.s_mid.quantile(.98); nrace = b.groupby("race_id").size()
    rules = {"F2": m[(m.s_mid >= c98)], "F4": m[(m.rmax >= rc) & (m.s_mid == m.rmax)]}
    print(f"線 98%={c98:.3f} レース最大75%点={rc:.3f}")
    for name, s in rules.items():
        s = s[s.date >= CUT].copy(); dates = set(s.date.dt.strftime("%Y-%m-%d")); raw = load_raw(set(s.race_id), dates)
        print(f"  払戻の表記エラー(3頭表記)で除外したレース累計: {len(set(BAD))}"); s = s[s.race_id.isin(raw)].copy(); print(f"\n######## {name}: 検証期間のフラグ馬 {len(s)}(払戻・馬単オッズあり)")
        rows = []
        for r in s.itertuples():
            od, pz = raw[r.race_id]; h = int(r.horse_number); n = int(nrace[r.race_id])
            k1c = n - 1; k1r = sum(v for k, v in pz.items() if k.split("-")[0] == str(h))
            cand = sorted(((v, k) for k, v in od.items() if k.split("-")[0] == str(h)))[:2]
            k2c = len(cand); k2r = sum(pz.get(k, 0) for _, k in cand)
            rows.append((r.race_id, r.date, r.grp, 1, r.ret, k1c, k1r, k2c, k2r))
        d = pd.DataFrame(rows, columns=["race_id", "date", "grp", "c0", "r0", "c1", "r1", "c2", "r2"]); d["r0"] = d.r0
        print(f"  K2 見送り(h1着の組が保存内に0): {(d.c2 == 0).sum()} / {len(d)}")
        for lab, ck, rk in (("K1 流し", "c1", "r1"), ("K2 人気2点", "c2", "r2")):
            dd = d[d.c2 > 0] if lab.startswith("K2") else d
            dd = dd.assign(c0=dd.c0 * 1.0)
            x = dd[["race_id"]].copy(); x["ck"] = dd[ck] * 1.0; x["rk"] = dd[rk]; x["c0"] = dd.c0; x["r0"] = dd.r0
            pt, diff, lo = boot(x, ["ck", "rk", "c0", "r0"])
            kr = x.rk.sum() / x.ck.sum() * 100
            # P2: Kの絶対ROIの99%CI
            rng = np.random.default_rng(11); g = x.groupby("race_id")[["ck", "rk"]].sum().values; kk = len(g)
            bs = np.array([g[ix].sum(0)[1] / g[ix].sum(0)[0] * 100 for ix in (rng.integers(0, kk, kk) for _ in range(5000))])
            n_hit = (x.rk > 0).mean() * 100
            print(f"  {lab}: 賭け{int(x.ck.sum())}円分 ROI {kr:.1f}% 99%CI[{np.quantile(bs,.005):.1f},{np.quantile(bs,.995):.1f}] / 同じ馬の単勝K0 {pt[1]:.1f}% / 差 {diff:+.1f}pt 99%CI[{lo[0]:+.1f},{lo[1]:+.1f}]  的中馬の割合 {n_hit:.1f}%")
            print(f"    P1(単勝より良い): {'成立' if lo[0] > 0 else '不成立'}  P2(ROI下限>100%): {'成立' if np.quantile(bs,.005) > 100 else '不成立'}")
            top = x.sort_values("rk", ascending=False); print(f"    払戻上位20件を除くROI: {top.iloc[20:].rk.sum() / top.iloc[20:].ck.sum() * 100:.1f}%")
            for y in (2024, 2025, 2026):
                yy = dd[dd.date.dt.year == y]; print(f"    {y}: K {yy[rk].sum()/yy[ck].sum()*100:.1f}% / K0 {yy.r0.sum()/yy.c0.sum()*100:.1f}% (馬{len(yy)})")


if __name__ == "__main__":
    main()
