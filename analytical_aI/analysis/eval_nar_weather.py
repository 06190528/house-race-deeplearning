"""NAR T-0土台(eval_nar_screenの基準P)に、気象の束を足して、純貢献を4窓WFで判定する(段階2・4のNAR版)。
使い方: nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_weather [--seeds 5] [--seed-base 100] [--out runs/nar_weather] [--bundles WD_v2 WH CAL WHP] > logs/nohup_nar_weather.out 2>&1 &
  事前登録: memos/WORKLOG.md 20261206「気象データの再検証」。判定はeval_nar_screenと同じ(プール差>=+0.0005 かつ 99%CI下限>0 かつ 4窓中3窓以上で正)。
  束: WD_v2 = 日別v2の6列(wd_*。発走後を含む上限・参考) / WH = 時間別8列(w_*。発走時台以前=実運用可)。CAL=暦のみ(doy_sin,doy_cos) / WHP=時間別プラセボ。基準Pは runs/nar_weather/base_w*.pkl に自分で作る(runs/nar_screen の基準は、現在のデータとレース集合が2件ずれていたため再利用しない)。
  前提: data/cache/extra_weather_dv2.pkl, extra_weather_hourly.pkl(weather_recheck.py build)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp
from analytical_aI.analysis.weather_recheck import DCOLS, HCOLS, extra_path

BUNDLES = {"WD_v2": ("weather_dv2", DCOLS), "WH": ("weather_hourly", HCOLS),
           "CAL": ("weather_cal", ["doy_sin", "doy_cos"]), "WHP": ("weather_hourly_placebo", [c + "_pl" for c in HCOLS])}   # CAL=暦のみ、WHP=時間別のプラセボ(364日前の気象)

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--bundles", nargs="+", default=["WD_v2", "WH"])
    ap.add_argument("--seed-base", type=int, default=100); ap.add_argument("--out", default="runs/nar_weather")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    key = df[["race_id", "horse_number"]].copy(); key["race_id"] = key["race_id"].astype(str); key["horse_number"] = key["horse_number"].astype(int)
    for _, (nm, cols) in BUNDLES.items():
        if all(c in df.columns for c in cols): continue   # CAL は前処理済みの doy 列をそのまま使う(追加列で上書きしない)
        ex = pd.read_pickle(extra_path(nm)); ex["horse_number"] = ex["horse_number"].astype(int)
        m = key.merge(ex, on=["race_id", "horse_number"], how="left"); assert len(m) == len(df)
        for c in cols: df[c] = m[c[:-3] if c.endswith("_pl") else c].values   # 対照(_pl)は列名を分ける(同名だと実気象を上書きする)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP and f not in ("doy_sin", "doy_cos")]   # 20261207以降 FEATURE_COLS は暦を含む。この評価の基準は暦を除いた26個(暦は CAL 束で足す)
    seeds = [a.seed_base + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True)   # runs/nar_screen は他のセッションの基準(今のデータとレース集合が2件ずれていた)なので使わず、基準も自分で取り直す
    for bn in a.bundles:
        cols = BUNDLES[bn][1]
        print(f"[{bn}] 被覆(NAR行): " + ", ".join(f"{c}={d[c].notna().mean():.3f}" for c in cols), flush=True)
        b, c = [], []
        for i, (s0, e0) in enumerate(WINS):
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            fb = os.path.join(out, f"base_w{i}.pkl")
            if os.path.exists(fb):
                bb = pd.read_pickle(fb); miss = set(te["race_id"]) - set(bb["race_id"]); assert set(bb["race_id"]) <= set(te["race_id"]), f"窓{i}: 基準にテストに無いレースがある"; print(f"  窓{i}: 基準が予測しなかったテストのレース {len(miss)}/{te['race_id'].nunique()}", flush=True)   # fit_predict は予測できないレースを落とす(約2件)
            else:
                bb = P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre"); bb.to_pickle(fb)
            b.append(bb)
            fc = os.path.join(out, f"{bn}_w{i}.pkl")
            if os.path.exists(fc): c.append(pd.read_pickle(fc))
            else:
                r = P.fit_predict(tr, te, base + cols, seeds, a.workers, "odds_pre"); r.to_pickle(fc); c.append(r)
            print(f"  窓{i} done (train {len(tr)}, test {len(te)})", flush=True)
        diffs, per = [], []
        for rb, rc in zip(b, c):
            x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
        allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
        m_, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
        ok = m_ >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
        print(f"{bn}: 追加{cols}\n  プール差 {m_:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
        json.dump({"cols": cols, "mean": m_, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, f"result_{bn}.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
