"""
市場残差の安価なスクリーニング: 気象(湿度・気温・降水・風)とオッズ変動(shrink_ratio)が、市場の見落としを含むか。
残差 = 勝ち(0/1) − 市場暗黙勝率(控除率を正規化)。区分ごとの平均残差とz値、全買いROIを出す。
残差≈0なら織り込み済み(特徴量にしても伸びない)。z>3程度の区分があれば候補。
実行: .venv/bin/python3 -m analytical_aI.analysis.market_residual_screen
"""
import json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_process_race_data

df = pd.DataFrame(load_and_process_race_data(str(DATA_PATH)))
dates = json.load(open(os.path.join(root, "data", "race_dates.json"), encoding="utf-8"))
df["race_id"] = df["race_id"].astype(str)
df["date"] = df["race_id"].map({str(k): str(v) for k, v in dates.items()})
df = df.dropna(subset=["date"])
df = df[df["race_id"].str[4:6] != "65"]
df = df[df.groupby("race_id")["time"].transform("min") <= 160]
df["odds"] = pd.to_numeric(df["odds"], errors="coerce"); df = df[df["odds"] > 0].copy()
df["win"] = (pd.to_numeric(df["rank"], errors="coerce") == 1).astype(int)
inv = 1.0 / df["odds"]; df["p_mkt"] = inv / inv.groupby(df["race_id"]).transform("sum")
df["resid"] = df["win"] - df["p_mkt"]; df["ret"] = df["win"] * df["odds"]
w = json.load(open(os.path.join(root, "data", "weather_daily.json")))
for k in ["humidity", "temp_mean", "precip", "wind_speed"]:
    df[k] = [(w.get(f"{r[4:6]}_{d}") or {}).get(k) for r, d in zip(df["race_id"], df["date"])]

def summ(g):
    n = len(g); se = g["resid"].std() / np.sqrt(n)
    return pd.Series({"N": n, "残差pt": g["resid"].mean()*100, "z": g["resid"].mean()/se, "ROI%": g["ret"].mean()*100})
pd.set_option("display.width", 200)
print("カラム確認(馬番列):", [c for c in df.columns if "num" in c.lower() or "umaban" in c.lower()][:5])
# 天候×芝/ダ: 気象で人気馬/穴馬の評価が歪むか → 人気帯(市場勝率)で層別
df["pop"] = pd.cut(df["p_mkt"], [0, .03, .08, .2, 1], labels=["大穴<3%", "穴3-8%", "中8-20%", "人気>20%"])
for k in ["humidity", "temp_mean", "precip", "wind_speed"]:
    d = df.dropna(subset=[k]).copy()
    d["bin"] = pd.qcut(d[k].rank(method="first"), 4, labels=["Q1低", "Q2", "Q3", "Q4高"])
    print(f"\n=== {k}(4分位) × 芝/ダ × 人気帯 : |z|>3 だけ表示 ===")
    t = d.groupby(["track_type", "bin", "pop"], observed=True).apply(summ)
    print(t[t["z"].abs() > 3].round(2).to_string() or "なし")
    print("全体のz最大:", round(t["z"].abs().max(), 2), " 区分数:", len(t))

# オッズ変動
od = json.load(open(os.path.join(root, "data", "keibaodds_tanpuku.json")))
rows = [(r, int(h), v["shrink_ratio"]) for r, x in od.items() for h, v in x["horses"].items() if v.get("shrink_ratio")]
so = pd.DataFrame(rows, columns=["race_id", "hn", "shrink"])
hn = next((c for c in ["horse_number", "umaban", "horse_num"] if c in df.columns), None)
if hn:
    m = df.merge(so, left_on=["race_id", pd.to_numeric(df[hn], errors="coerce")], right_on=["race_id", "hn"])
    print(f"\n=== shrink_ratio(early/final; >1=買われた) N={len(m)} races={m.race_id.nunique()} ===")
    m["bin"] = pd.qcut(m["shrink"].rank(method="first"), 5, labels=["Q1(売られた)", "Q2", "Q3", "Q4", "Q5(買われた)"])
    print(m.groupby("bin", observed=True).apply(summ).round(2).to_string())
