"""市場の薄さ別の診断(事前登録 memos/prereg_thin.md の実装。区分・a・判定は固定。変えない)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_thin_market_nar [--run nar_O_s100] [--which cand|base] [--boot 2000]
入力: runs/<run>/<which>_w0..3.pkl(race_id,date,win,pm,pk_used,pk_final,o_used,o_final)。再学習なし。
出力: 標準出力(memos/logs/diag_thin_market.txt に tee してよい)。
検定1(主): p_a ∝ pk_final^(1-a) pm^a(レース内正規化)、a=0.3固定。gain=勝ち馬のlog p_a - log pk_final のレース平均。
  P1=最薄セル(その他×前半)の99%CI下限>0。P2=最薄-最厚(南関東×後半)の差の99%CI下限>0。
検定2(副): セル別に win~logit(pk_final) の傾きb(レース単位ブートストラップ)。P3=最薄のbが最厚より小さく差の95%CI上限<0。
参考(判定に使わない): a曲線、全頭買いROI(払戻=確定オッズ)。
"""
import argparse, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
A_MAIN = 0.3; A_CURVE = [0.1, 0.2, 0.3, 0.5, 1.0]
THIN, THICK = ("その他", "前半1-6R"), ("南関東", "後半7-12R")


def load(run, which):
    d = pd.concat([pd.read_pickle(os.path.join(root, "runs", run, f"{which}_w{i}.pkl")) for i in range(4)], ignore_index=True)
    rid = d.race_id.astype(str); v = rid.str[4:6]; rno = rid.str[-2:].astype(int)
    d["grp"] = np.where(v.isin(["42", "43", "44", "45"]), "南関東", "その他"); d["half"] = np.where(rno <= 6, "前半1-6R", "後半7-12R")
    for c in ("pm", "pk_final"): d[c] = d[c] / d.groupby("race_id")[c].transform("sum")   # レース内正規化
    return d


def race_gain(d, a):
    """レースごとの gain(勝ち馬1頭のレースのみ)。"""
    x = d.copy(); x["w"] = np.exp((1 - a) * np.log(x.pk_final) + a * np.log(x.pm)); x["w"] /= x.groupby("race_id")["w"].transform("sum")
    wn = x[x.win].drop_duplicates("race_id")
    return pd.Series(np.log(wn.w.values) - np.log(wn.pk_final.values), index=wn.race_id.values)


def boot_mean(v, B, rng):
    n = len(v); m = np.array([v[rng.integers(0, n, n)].mean() for _ in range(B)]); return v.mean(), m


def slope(x, y, iters=8):
    X = np.column_stack([np.ones_like(x), x]); b = np.array([0.0, 1.0])
    for _ in range(iters):
        p = 1 / (1 + np.exp(-X @ b)); W = p * (1 - p); b = b + np.linalg.solve(X.T @ (X * W[:, None]) + 1e-9 * np.eye(2), X.T @ (y - p))
    return b[1]


def boot_slope(d, B, rng):
    d = d.assign(lg=np.log(d.pk_final / (1 - d.pk_final))); g = {r: (x.lg.values, x.win.values.astype(float)) for r, x in d.groupby("race_id")}
    ids = list(g); b0 = slope(d.lg.values, d.win.values.astype(float)); bs = []
    for _ in range(B):
        pick = rng.integers(0, len(ids), len(ids)); x = np.concatenate([g[ids[i]][0] for i in pick]); y = np.concatenate([g[ids[i]][1] for i in pick]); bs.append(slope(x, y))
    return b0, np.array(bs)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--run", default="nar_O_s100"); ap.add_argument("--which", default="cand"); ap.add_argument("--boot", type=int, default=2000)
    a = ap.parse_args(); rng = np.random.default_rng(7)
    d = load(a.run, a.which); print(f"{a.run}/{a.which}: {d.race_id.nunique()}レース {len(d)}頭")
    cells = [(g, h) for g in ("その他", "南関東") for h in ("前半1-6R", "後半7-12R")]
    print("\n== 検定1: 確定市場との混合 gain(レース平均。+ならモデルが確定市場に無い情報を足している)==")
    res = {}
    for c in cells:
        s = d[(d.grp == c[0]) & (d.half == c[1])]
        row = {"n_races": s.race_id.nunique()}
        for aa in A_CURVE:
            gv = race_gain(s, aa).values; row[f"a={aa}"] = gv.mean()
        gv = race_gain(s, A_MAIN).values; m, bs = boot_mean(gv, a.boot, rng); res[c] = (m, bs)
        row["99%CI(a=0.3)"] = f"[{np.quantile(bs, .005):+.5f}, {np.quantile(bs, .995):+.5f}]"
        print(c, {k: (round(v, 5) if isinstance(v, float) else v) for k, v in row.items()})
    m1, b1 = res[THIN]; m2, b2 = res[THICK]; diff = b1 - b2
    print(f"\nP1 最薄{THIN}: gain={m1:+.5f} 99%CI下限={np.quantile(b1, .005):+.5f} -> {'成立' if np.quantile(b1, .005) > 0 else '不成立'}")
    print(f"P2 最薄-最厚: 差={m1 - m2:+.5f} 99%CI=[{np.quantile(diff, .005):+.5f}, {np.quantile(diff, .995):+.5f}] -> {'成立' if np.quantile(diff, .005) > 0 else '不成立'}")
    print("\n== 検定2: 確定市場の較正の傾きb (b<1=大穴の過大評価)。参考: 全頭買いROI ==")
    sl = {}
    for c in cells:
        s = d[(d.grp == c[0]) & (d.half == c[1])]; b0, bs = boot_slope(s, max(200, a.boot // 10), rng); sl[c] = (b0, bs)
        roi = (s.win * s.o_final).mean() * 100
        print(c, f"b={b0:.4f} 95%CI=[{np.quantile(bs, .025):.4f}, {np.quantile(bs, .975):.4f}]  全頭ROI={roi:.2f}%")
    (bt, bst), (bk, bsk) = sl[THIN], sl[THICK]; dd = bst - bsk
    print(f"\nP3 最薄b-最厚b={bt - bk:+.4f} 95%CI=[{np.quantile(dd, .025):+.4f}, {np.quantile(dd, .975):+.4f}] -> {'成立(薄いほどbが小さい)' if np.quantile(dd, .975) < 0 else '不成立'}")


if __name__ == "__main__":
    main()
