"""
市場残差検定: 「夏は牝馬」は単勝オッズに織り込み済みか？

各馬について 市場の暗黙勝率 p_mkt = (1/odds) / レース内の合計(控除率を正規化) を出し、
実際の勝ち(0/1)との差(残差)を 性別×夏フラグ別に集計する。
残差≈0 なら市場は織り込み済み(特徴量を足しても回収率は伸びない)。
ROI列は「そのグループの馬を全部単勝100円買い」した回収率。

実行: .venv/bin/python3 -m analytical_aI.analysis.market_residual_seasonal
結果: memos/reports/ に手で転記する(標準出力のみ)。
"""
import json, os, sys
import numpy as np
import pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_process_race_data

df = pd.DataFrame(load_and_process_race_data(str(DATA_PATH)))
dates = json.load(open(os.path.join(root, "data", "race_dates.json"), encoding="utf-8"))
df["race_id"] = df["race_id"].astype(str)
df["date"] = df["race_id"].map({str(k): str(v) for k, v in dates.items()})
df = df.dropna(subset=["date"])
df["month"] = df["date"].str[4:6].astype(int)
df = df[df["race_id"].str[4:6] != "65"]
df = df[df.groupby("race_id")["time"].transform("min") <= 160]
df["odds"] = pd.to_numeric(df["odds"], errors="coerce")
df = df[df["odds"] > 0].copy()
df["win"] = (pd.to_numeric(df["rank"], errors="coerce") == 1).astype(int)
inv = 1.0 / df["odds"]
df["p_mkt"] = inv / inv.groupby(df["race_id"]).transform("sum")
df["summer"] = df["month"].isin([6, 7, 8, 9]).astype(int)
df["ret"] = df["win"] * df["odds"]
df["resid"] = df["win"] - df["p_mkt"]

def summarize(g):
    n = len(g)
    se = g["resid"].std() / np.sqrt(n)
    return pd.Series({"N": n, "実勝率%": g["win"].mean()*100, "市場勝率%": g["p_mkt"].mean()*100,
                      "残差pt": g["resid"].mean()*100, "残差SEpt": se*100,
                      "z": g["resid"].mean()/se, "ROI%": g["ret"].mean()*100})

pd.set_option("display.width", 200)
print("=== 性別×夏(6-9月) ===")
print(df.groupby(["sex", "summer"]).apply(summarize).round(2).to_string())
print("\n=== 牝馬 月別 ===")
print(df[df.sex == "牝"].groupby("month").apply(summarize).round(2).to_string())
# 差の差: (牝 夏−非夏) の残差
a = df[(df.sex == "牝") & (df.summer == 1)]["resid"]; b = df[(df.sex == "牝") & (df.summer == 0)]["resid"]
d = a.mean() - b.mean(); se = np.sqrt(a.var()/len(a) + b.var()/len(b))
print(f"\n牝馬の残差 夏−非夏 = {d*100:.3f}pt (SE {se*100:.3f}, z={d/se:.2f})")
