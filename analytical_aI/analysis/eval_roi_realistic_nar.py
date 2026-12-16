"""実運用に近いROI検定(事前登録 memos/prereg_roi_other.md の実装。閾値・基準は固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.eval_roi_realistic_nar [--run nar_O_s100] [--which cand] [--thr 1.1] [--boot 2000]
選択=pm*o_used>thr(T-0で分かる値のみ)、払戻=o_final(確定オッズ)。単勝100円。レース単位ブートストラップ。
出力: 競馬場群別(その他/南関東/全体)と窓別のROI・賭け数・95%CI。参考として thr=1.0/1.2/1.3 と全頭買い。
成立の基準(その他): CI下限>100% かつ 4窓中3窓以上>100%(別seedは --run で再実行)。
"""
import argparse, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))


def load(run, which):
    ds = []
    for i in range(4):
        d = pd.read_pickle(os.path.join(root, "runs", run, f"{which}_w{i}.pkl")).reset_index(drop=True); d["win_i"] = i; ds.append(d)
    d = pd.concat(ds, ignore_index=True); rid = d.race_id.astype(str)
    d["grp"] = np.where(rid.str[4:6].isin(["42", "43", "44", "45"]), "南関東", "その他")
    d["ret"] = np.where(d.win, d.o_final, 0.0); d["ev"] = d.pm * d.o_used
    return d


def roi(s, B, rng):
    """s: 賭けた馬の行。レースごとの (賭け数, 払戻) を作りブートストラップ。"""
    if len(s) == 0: return 0, np.nan, (np.nan, np.nan)
    g = s.groupby("race_id").agg(n=("ret", "size"), r=("ret", "sum")); n = g.n.values; r = g.r.values; k = len(g)
    pt = r.sum() / n.sum() * 100
    bs = np.empty(B)
    for b in range(B):
        ix = rng.integers(0, k, k); bs[b] = r[ix].sum() / max(n[ix].sum(), 1) * 100
    return int(n.sum()), pt, (np.quantile(bs, .025), np.quantile(bs, .975))


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--run", default="nar_O_s100"); ap.add_argument("--which", default="cand"); ap.add_argument("--thr", type=float, default=1.1); ap.add_argument("--boot", type=int, default=2000)
    a = ap.parse_args(); rng = np.random.default_rng(7); d = load(a.run, a.which)
    print(f"{a.run}/{a.which}  選択: pm*o_used>{a.thr}  払戻: 確定オッズ  レース{d.race_id.nunique()}")
    for thr in [a.thr] + [t for t in (1.0, 1.2, 1.3) if t != a.thr]:
        print(f"\n== しきい値 {thr}{'(主)' if thr == a.thr else '(参考)'} ==")
        for g in ("その他", "南関東", "全体"):
            s = d[(d.ev > thr) & ((d.grp == g) | (g == "全体"))]; n, pt, ci = roi(s, a.boot, rng)
            print(f"  {g}: 賭け{n} ROI={pt:.1f}% 95%CI=[{ci[0]:.1f},{ci[1]:.1f}]")
        if thr == a.thr:
            wins = []
            for i in range(4):
                s = d[(d.ev > thr) & (d.grp == "その他") & (d.win_i == i)]; n, pt, ci = roi(s, 500, rng); wins.append(pt)
                print(f"    その他 窓{i}: 賭け{n} ROI={pt:.1f}%")
            s = d[(d.ev > thr) & (d.grp == "その他")]; _, pt, ci = roi(s, a.boot, rng)
            ok = ci[0] > 100 and sum(w > 100 for w in wins) >= 3
            print(f"  主検定(その他): CI下限{ci[0]:.1f}% 100%超の窓{sum(w > 100 for w in wins)}/4 -> {'成立(seed200で要再現)' if ok else '根拠なし(保留)'}")
    print("\n参考: 全頭買い ROI その他=%.1f%% 南関東=%.1f%%" % tuple(d[d.grp == g].ret.mean() * 100 for g in ("その他", "南関東")))


if __name__ == "__main__":
    main()
