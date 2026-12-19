"""混戦度×穴(T-0オッズ10〜30倍)を、モデルの期待値 pm*o_used>=theta で選んだときの単勝ROI(事前登録: memos/prereg_chaos_longshot_ev.md)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_chaos_longshot_ev_nar [--run nar_O_s100] [--which cand] [--boot 2000]
入力: runs/<run>/<which>_w0〜3.pkl。混戦度=市場エントロピーH(pk_used)の3分位(全レース)。
出力: 混戦度(低/中/高)×theta(1.0/1.1/なし)ごとの 賭け数・的中率・ROI(95%CI, ROI-2.4SE)・窓別ROI・的中数/Σpm。主セル=高混戦・theta=1.1。
"""
import argparse
import numpy as np, pandas as pd
from analytical_aI.analysis.eval_nar_win_combo import load

ap = argparse.ArgumentParser(); ap.add_argument("--run", default="nar_O_s100"); ap.add_argument("--which", default="cand"); ap.add_argument("--boot", type=int, default=2000)
a = ap.parse_args(); rng = np.random.default_rng(5)
d = load(a.run, a.which); d["race_id"] = d.race_id.astype(str)
pn = d.pk_used / d.groupby("race_id").pk_used.transform("sum")
H = (-(pn * np.log(pn.clip(1e-9)))).groupby(d.race_id).sum()
d["q"] = d.race_id.map(pd.qcut(H, 3, labels=["低", "中", "高"]))
band = d[(d.o_used >= 10) & (d.o_used < 30)]
print(f"{a.run}/{a.which} レース{d.race_id.nunique()}  10〜30倍の馬 {len(band)}頭")
for q in ["高", "中", "低"]:
    for th in [1.1, 1.0, None]:
        s = band[(band.q == q) & ((band.ev1 >= th) if th else True)]
        tag = " (主セル)" if (q, th) == ("高", 1.1) else ""
        if len(s) < 30: print(f"混戦{q} θ={th}: {len(s)}頭(少なすぎ){tag}"); continue
        g = s.groupby("race_id").agg(n=("ret", "size"), r=("ret", "sum"), w=("win_i", "first")); n, r, k = g.n.values, g.r.values, len(g)
        bs = np.array([(lambda ix: r[ix].sum() / n[ix].sum() * 100)(rng.integers(0, k, k)) for _ in range(a.boot)])
        roi = r.sum() / n.sum() * 100; se = bs.std()
        wroi = [g[g.w == i].r.sum() / max(g[g.w == i].n.sum(), 1) * 100 for i in range(4)]
        print(f"混戦{q} θ={th}{tag}: {k}R/{len(s)}頭 的中率{s.win.mean():.3f} 実/Σpm={s.win.sum() / s.pm.sum():.2f} ROI={roi:.1f}% CI[{np.quantile(bs, .025):.1f},{np.quantile(bs, .975):.1f}] ROI-2.4SE={roi - 2.4 * se:.1f} 窓別{'/'.join(f'{x:.0f}' for x in wroi)}")
