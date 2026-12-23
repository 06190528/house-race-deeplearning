"""keep_dnf の検査。使い方: python -m analytical_aI.analysis.check_keep_dnf   (先に keep_dnf を実行しておく)
①中止馬の行数と、従来の前処理とのレース・行の差 ②予測に使う列の欠損率を、同じレース内の中止馬と完走馬で比べる(中止馬だけ欠損が多い列は結果が漏れる)
従来の前処理は data/cache/preprocessed_base_check.pkl に一度だけ作る(既存の preprocessed.pkl は読み書きしない)。
"""
import os, pickle
import pandas as pd
from analytical_aI.data.keep_dnf import OUT, ROOT
from analytical_aI.data.preprocessor import FEATURE_COLS
from analytical_aI.analysis.predict_nar_v1 import B1_COLS

BASE = ROOT / "data/cache/preprocessed_base_check.pkl"
K = ["race_id", "horse_number"]


def main():
    if not BASE.exists():
        from analytical_aI.data.loader import load_and_process_race_data
        from analytical_aI.data.preprocessor import preprocess_data
        with open(BASE, "wb") as f:
            pickle.dump({"df": preprocess_data(load_and_process_race_data(str(ROOT / "functions/scrape/raceData")))[0]}, f, protocol=5)
    a, b = (pd.read_pickle(p)["df"] for p in (BASE, OUT))
    x = b[b["dnf"]]; nar = x["race_id"].astype(str).str[4:6].astype(int) > 10
    print(f"行 従来 {len(a)} / 新 {len(b)} / 中止 {len(x)}(NAR {nar.sum()}) / 中止以外の行の差 {len(b) - len(x) - len(a)}")
    print("レース 従来", a.race_id.nunique(), "新", b.race_id.nunique(), "/ 中止馬に着順1〜3が付いた行", int((x["rank"] <= 3).sum()))
    y = b[b.race_id.isin(set(x.race_id))]
    cols = [c for c in dict.fromkeys(FEATURE_COLS + B1_COLS) if c in b.columns]
    r = pd.DataFrame({"中止": y[y.dnf][cols].isna().mean(), "完走": y[~y.dnf][cols].isna().mean()}); r["差"] = r["中止"] - r["完走"]
    print(len(cols), "列 / 欠損率の差が大きい順"); print(r.sort_values("差", ascending=False).head(10).round(3).to_string())
    m = a.merge(b[~b.dnf], on=K, suffixes=("_a", "_b"), validate="1:1")
    d = {c: float(((m[c + "_a"].astype(str) != m[c + "_b"].astype(str))).mean()) for c in cols if c not in K}
    print("完走馬の値が変わった割合(上位)", {k: round(v, 4) for k, v in sorted(d.items(), key=lambda z: -z[1])[:10]})


if __name__ == "__main__":
    main()
