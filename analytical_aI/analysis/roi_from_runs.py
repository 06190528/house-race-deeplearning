"""eval_nar_extra の出力(runs/<out>/base_w*.pkl, cand_w*.pkl)から、単勝ROIを計算する(基準 vs 候補)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.roi_from_runs --run runs/nar_M_s100 [--until 2026-12-11]
  賭け: EV=pm×T-0オッズ(o_used) > 閾値 かつ pm>0.03 の馬に各100円。払戻は確定オッズ(o_final)。eval_v2_preclose.summarize と同じ規則。
  CI: レース単位ブートストラップ(2000回)。注意: 窓4の最後は評価時点のデータ末尾まで(--until で切る)。ROIは判定に使わない(参考)。
"""
import argparse, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))

def roi(d, ev_t, p_t, rng):
    m = ((d.pm * d.o_used) > ev_t) & (d.pm > p_t)
    stake = m.values * 100.0; ret = stake * d.o_final.values * d.win.values
    codes = pd.factorize(d.race_id)[0]; k = codes.max() + 1
    s_ = np.bincount(codes, stake, k); r_ = np.bincount(codes, ret, k)
    idx = rng.integers(0, k, (2000, k)); ss = s_[idx].sum(1); rr = r_[idx].sum(1)
    x = np.where(ss > 0, rr / np.where(ss > 0, ss, 1) * 100, np.nan)
    if stake.sum() == 0: return None
    return ret.sum() / stake.sum() * 100, np.nanquantile(x, .025), np.nanquantile(x, .975), int(m.sum()), float(d[m].win.mean() * 100)

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--run", required=True); ap.add_argument("--until", default="2026-12-11"); a = ap.parse_args()
    rng = np.random.default_rng(5); out = {}
    for kind in ("base", "cand"):
        fs = [os.path.join(root, a.run, f"{kind}_w{i}.pkl") for i in range(4)]
        d = pd.concat([pd.read_pickle(f) for f in fs], ignore_index=True)
        d = d[d["date"] <= pd.Timestamp(a.until)]; out[kind] = d
        print(f"== {kind}: {a.run} 〜{a.until} レース{d.race_id.nunique()} 馬{len(d)} 期間 {d['date'].min().date()}〜{d['date'].max().date()}")
        for ev_t in (1.0, 1.05, 1.10, 1.20):
            r = roi(d, ev_t, .03, rng)
            print(f"  EV>{ev_t}&p>.03: " + ("賭けなし" if r is None else f"ROI {r[0]:6.1f}% 95%CI[{r[1]:.1f},{r[2]:.1f}] 賭け{r[3]} 的中{r[4]:.1f}%"))
    # 窓別(主ルール EV>1.10)
    print("-- 窓別 EV>1.10&p>.03 (基準 / 候補)")
    for i in range(4):
        row = []
        for kind in ("base", "cand"):
            d = pd.read_pickle(os.path.join(root, a.run, f"{kind}_w{i}.pkl")); d = d[d["date"] <= pd.Timestamp(a.until)]
            r = roi(d, 1.10, .03, rng); row.append("-" if r is None else f"{r[0]:.1f}%(n={r[3]})")
        print(f"  窓{i}: {row[0]} / {row[1]}")

if __name__ == "__main__":
    main()
