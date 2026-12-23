"""JRAの補完を反映した表(nar_t0f)と旧い表(nar_t0)を、同じ構成・同じseedで比べる。登録 memos/prereg_nar_fill.md
使い方: python -m analytical_aI.analysis.eval_nar_t0_fill [--seed-base 100] [--seeds 5] [--workers 5]
構成は P+R+B1+O+combo5(現行HP)。旧い表の予測は runs/nar_t0/<旧ID>/ に保存済みならそれを使う。最終確認用は評価しない。
"""
import argparse, json, os
import numpy as np, pandas as pd
from analytical_aI.analysis import eval_nar_t0 as T

SPEC = "P+R+B1+O+M:m_vchg,m_vnew,m_nven,m_lchg,m_vchg3+A:a_age_rt_dev,a_gain180,a_gain365+R2:rt2,rt2_rel,rt2_n,rt2_chg,rt2_diff+T2:t2_chg,t2_n_cur,t2_days_cur,t2_gain,t2_first+F:f_e,f_e_rel,f_nfront,f_ahead,f_lone,f_front_share"


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seed-base", type=int, default=100); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=5); a = ap.parse_args(); res = []; keep = None
    for nm in ("nar_t0", "nar_t0f"):
        meta = json.load(open(os.path.join(T.root, f"data/cache/{nm}.json"))); d = pd.read_pickle(os.path.join(T.root, f"data/cache/{nm}.pkl")); fs = T.feats_of(SPEC, meta, d)
        k = (fs, d[T.KEY + ["label", "odds", "odds_pre", "date"]].reset_index(drop=True)); assert keep is None or (keep[0] == fs and keep[1].equals(k[1])), "行・列順・正解・オッズが旧い表と違う"; keep = k
        h, r = T.predict(d, fs, meta, a); print(nm, meta["id"], h, "列", len(fs), "市場(T-0)との差", *T.vs_market(r), flush=True); res.append(r); del d
    ds = []
    for x, y in zip(*res): u, v = T.winner_logp(x), T.winner_logp(y); assert u.index.equals(v.index); ds.append((v - u).values)
    z = np.concatenate(ds); bs = T.E._boot_means(z, np.random.default_rng(7)); lo, hi = np.quantile(bs, .005), np.quantile(bs, .995); per = [float(x.mean()) for x in ds]
    print(f"seed{a.seed_base} 新−旧 {z.mean():+.5f} SE {z.std()/len(z)**.5:.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p, 5) for p in per]} n={len(z)} 明らかな悪化 {'あり' if hi < 0 else 'なし'} ゲート {'満たす' if z.mean() >= .0005 and lo > 0 and sum(p > 0 for p in per) >= 3 else '満たさない'}")


if __name__ == "__main__":
    main()
