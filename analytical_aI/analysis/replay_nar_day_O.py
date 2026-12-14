"""指定日のNARを、束Oあり/なしで学習し直して予想し、結果と市場(発走前オッズ)を比べる。
使い方: .venv/bin/python3 -m analytical_aI.analysis.replay_nar_day_O --date 2026-12-13 [--seeds 5 --workers 5]
前提: data/keibaodds_timeseries_nar.json にその日が入っていること(keibaodds取得→parse_keibaodds_timeseries_nar.py)。
動作: 基準=35特徴量+B1(eval_nar_extraと同じ)。学習=その日より前の全NAR、テスト=その日。束Oはその日の列を、同じ make() で作る
  (学習側の束Oは data/cache/extra_O.pkl。その日の行はここで作る)。odds_pre=発走約1分前の単勝(最後のclockラベル)。
出力: 勝ち馬のlog p(基準/束Oあり/発走前オッズの市場/確定オッズの市場)、的中数、参考ROI(EV閾値別、確定払戻)、レースごとのCSV。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import winner_logp
from analytical_aI.analysis.build_extra_o import make, COLS
from analytical_aI.analysis.eval_nar_extra import B1


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--date", required=True)
    ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=5); ap.add_argument("--seed-base", type=int, default=100)
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl"))
    ts = json.load(open(os.path.join(root, "data/keibaodds_timeseries_nar.json")))
    day = a.date.replace("-", "")
    sub = {k: v for k, v in ts.items() if str(k).startswith(day[:4]) and k in set(df.loc[df["date"] == pd.Timestamp(a.date), "race_id"].astype(str))}
    d_day, bad = make(sub)
    print(f"{a.date}: 時系列のあるレース {len(sub)}, 束O行 {len(d_day)}, odds_pre後の時刻を使った件数 {bad}", flush=True)
    ex = pd.concat([ex[~ex["race_id"].astype(str).isin(set(d_day["race_id"].astype(str)))], d_day], ignore_index=True)
    ex["race_id"] = ex["race_id"].astype(str); ex["horse_number"] = ex["horse_number"].astype(int)
    key = df[["race_id", "horse_number"]].copy(); key["race_id"] = key["race_id"].astype(str); key["horse_number"] = key["horse_number"].astype(int)
    m = key.merge(ex[["race_id", "horse_number"] + COLS], on=["race_id", "horse_number"], how="left")
    for c in COLS: df[c] = m[c].values
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP] + B1
    base = [f for f in dict.fromkeys(base) if f not in COLS]
    tr = d[d["date"] < pd.Timestamp(a.date)]; te = d[d["date"] == pd.Timestamp(a.date)]
    print(f"train {len(tr)}行 / test {len(te)}行 ({te.race_id.nunique()}レース)", flush=True)
    seeds = [a.seed_base + i for i in range(a.seeds)]
    rb = P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre"); print("基準 done", flush=True)
    rc = P.fit_predict(tr, te, base + COLS, seeds, a.workers, "odds_pre"); print("束Oあり done", flush=True)
    rng = np.random.default_rng(7)
    def lp_pm(r, col): x = r.copy(); x["pm"] = x[col]; return winner_logp(x)
    lb, lc = winner_logp(rb), winner_logp(rc)
    lk = lp_pm(rb, "pk_used"); lf = lp_pm(rb, "pk_final")
    def ci(x): x = np.asarray(x.dropna()); bs = E._boot_means(x, rng); return float(x.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
    print(f"\n勝ち馬のlog p(平均) n={lb.notna().sum()}  基準 {lb.mean():+.4f}  束Oあり {lc.mean():+.4f}  発走前市場 {lk.mean():+.4f}  確定市場 {lf.mean():+.4f}")
    for name, x in (("束Oあり-基準", lc - lb), ("基準-発走前市場", lb - lk), ("束Oあり-発走前市場", lc - lk), ("束Oあり-確定市場", lc - lf)):
        mu, lo, hi = ci(x); print(f"  {name}: {mu:+.4f} 99%CI[{lo:+.4f},{hi:+.4f}]")
    # 的中
    out = []
    for nm, r, col in (("基準", rb, "pm"), ("束Oあり", rc, "pm"), ("発走前市場1位", rb, "pk_used")):
        top = r.loc[r.groupby("race_id")[col].idxmax()]
        out.append((nm, int(top["win"].sum()), len(top)))
    print("1位の的中:", ", ".join(f"{n} {w}/{t}" for n, w, t in out))
    # 参考ROI: EV=p*確定オッズ(買う前は不明なのでo_used=発走前オッズで判断、払戻は確定オッズ)
    for nm, r in (("基準", rb), ("束Oあり", rc)):
        r = r.copy(); r["ev"] = r["pm"] * r["o_used"]
        for th in (1.05, 1.10, 1.20):
            b = r[(r["ev"] > th) & (r["pm"] > 0.03)]
            ret = float((b["win"] * b["o_final"]).sum()); print(f"  参考ROI {nm} EV>{th}: {len(b)}点 的中{int(b['win'].sum())} 回収 {ret / max(len(b), 1) * 100:.1f}%")
    csv = os.path.join(root, f"memos/logs/nar_day_{a.date}_replay_O.csv")
    rb2 = rb.rename(columns={"pm": "pm_base"}).assign(pm_O=rc["pm"].values if len(rc) == len(rb) else np.nan)
    rb2.to_csv(csv, index=False); print("保存:", csv)


if __name__ == "__main__":
    main()
