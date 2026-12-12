"""指定日のJRAレースを、その日より前の全データで学習したモデルで予想し、勝ち馬のlog pを市場と比べる(参考の確認。標本が小さい)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.check_jra_day --date 2026-12-12 [--seeds 3]
  モデル: eval_v2と同じ(resid、確定オッズが土台、FEATURE_COLS)。束Rあり(35個)と、束Rなし(28個)を並べる。学習=日付<指定日のJRA+NAR全行。
"""
import argparse, os, sys
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.data.rating_features import R_COLS

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--date", required=True); ap.add_argument("--seeds", type=int, default=3); a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d0 = pd.Timestamp(a.date)
    tr = df[df["date"] < d0]; te = df[(df["date"] == d0) & (df["race_id"].str[4:6].astype(int) <= 10)].reset_index(drop=True)
    print(f"学習 {tr.race_id.nunique()}レース(〜{tr.date.max().date()})、テスト {te.race_id.nunique()}レース {len(te)}頭", flush=True)
    t, v = E._split_train_val(tr); v = v.reset_index(drop=True)
    sets = {"R35": [f for f in FEATURE_COLS if f in df.columns], "noR28": [f for f in FEATURE_COLS if f in df.columns and f not in R_COLS]}
    seeds = [100 + i for i in range(a.seeds)]
    _, st = E._race_index(te)
    te["pm"] = 1.0 / te["odds"]; te["pm"] = te["pm"] / te.groupby("race_id")["pm"].transform("sum")
    for name, fs in sets.items():
        with ThreadPoolExecutor(max_workers=3) as ex:
            models = [f.result() for f in [ex.submit(E._fit_one, t, v, fs, s, "resid") for s in seeds]]
        _, vst = E._race_index(v); T = E._fit_temperature(E._avg_score(models, v, fs), v, vst)
        te[name] = E._softmax(T * E._avg_score(models, te, fs), st, len(te)); print(name, "温度", round(T, 4), flush=True)
    win = te[te["rank"] == 1].drop_duplicates("race_id").set_index("race_id")
    print(f"勝ち馬のあるレース {len(win)}")
    for k in ["R35", "noR28"]:
        x = np.log(win[k]) - np.log(win["pm"]); print(f"  {k} − 市場: 平均 {x.mean():+.4f} (勝ち馬log p {np.log(win[k]).mean():.4f} / 市場 {np.log(win['pm']).mean():.4f}) 正のレース {(x>0).sum()}/{len(x)}")
    x = np.log(win["R35"]) - np.log(win["noR28"]); print(f"  束Rの純増(R35 − noR28): 平均 {x.mean():+.4f} 正のレース {(x>0).sum()}/{len(x)}")
    for k in ["R35", "noR28", "pm"]:
        top = te.loc[te.groupby("race_id")[k].idxmax()]; print(f"  最上位が勝った: {k} {(top['rank']==1).mean():.3f} ({int((top['rank']==1).sum())}/{len(top)})")

if __name__ == "__main__":
    main()
