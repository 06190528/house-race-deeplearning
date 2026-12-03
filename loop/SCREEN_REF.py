"""候補特徴量(約100個)を、過去のみで作り、市場残差との相関で絞り込む(devの期間は使わない)。
使い方: .venv/bin/python3 screen100.py   (プロジェクトルートで)  出力: screen100_result.csv
市場残差 r = 勝ち(0/1) - 市場勝率(1/オッズをレース内で正規化)。特徴量はレース内で平均を引き(race-demean)、
s_race = Σ f_dm * r をレース単位で集計 → t = mean(s)/se(レースでクラスタ)。期間: 2019-01 〜 2024-04-30。
"""
import sys, os
sys.path.insert(0, os.getcwd())
import numpy as np, pandas as pd
from analytical_aI.config.index import DATA_PATH
from analytical_aI.data.loader import load_and_preprocess_data
from analytical_aI.data.preprocessor import FEATURE_COLS

df, _ = load_and_preprocess_data(str(DATA_PATH))
df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
df["venue"] = df["race_id"].astype(str).str[4:6]
n = len(df)
win = (df["rank"] == 1).astype(float)
fs = df["field_size"].astype(float)
df["rr"] = df["rank"] / fs
df["top3"] = (df["rank"] <= 3).astype(float)
df["win"] = win
df["l3"] = pd.to_numeric(df["last_3f"], errors="coerce")
df["l3z"] = df.groupby("race_id")["l3"].transform(lambda x: (x - x.mean()) / (x.std() if x.std() > 0 else 1))
tm = pd.to_numeric(df["time"], errors="coerce")
df["tdiff"] = tm - df.groupby("race_id")["time"].transform(lambda x: pd.to_numeric(x, errors="coerce").min())
df["lodds"] = np.log(df["odds"].astype(float))
df["popr"] = df["popularity"] / fs
df["hw"] = pd.to_numeric(df["horse_weight"], errors="coerce")
df["wc"] = pd.to_numeric(df["weight_change"], errors="coerce")
df["wcar"] = pd.to_numeric(df["weight_carried"], errors="coerce")
df["prize_l"] = np.log1p(pd.to_numeric(df["prize"], errors="coerce").fillna(0))
cp = df["corner_passing"]
df["early_pos"] = cp.map(lambda v: v[0] if isinstance(v, (list, tuple)) and len(v) else np.nan) / fs
df["late_pos"] = cp.map(lambda v: v[-1] if isinstance(v, (list, tuple)) and len(v) else np.nan) / fs
df["pos_gain"] = df["early_pos"] - df["late_pos"]
df["distance"] = pd.to_numeric(df["distance"], errors="coerce")
df["dbucket"] = pd.cut(df["distance"], [0, 1300, 1700, 2100, 2600, 9999], labels=False).astype(float)
df["tt"] = df["track_type"].astype(str)
df["ym"] = df["date"].dt.year * 100 + df["date"].dt.month
feat = {}

# --- A. 馬の過去走(shift(1))の窓集計: 8指標 x 窓 ---
g = df.groupby("horse_id", sort=False)
bases = ["rr", "l3z", "tdiff", "lodds", "popr", "hw", "early_pos", "pos_gain", "prize_l", "top3", "win"]
for b in bases:
    sh = g[b].shift(1)
    shg = sh.groupby(df["horse_id"])
    for w in (2, 3, 5, 10):
        if b in ("win",) and w == 2:
            continue
        feat[f"h_{b}_mean{w}"] = shg.rolling(w, min_periods=1).mean().reset_index(level=0, drop=True)
    feat[f"h_{b}_last"] = sh
for b in ["rr", "l3z", "lodds", "early_pos"]:
    shg = g[b].shift(1).groupby(df["horse_id"])
    feat[f"h_{b}_std5"] = shg.rolling(5, min_periods=3).std().reset_index(level=0, drop=True)
    feat[f"h_{b}_best5"] = shg.rolling(5, min_periods=1).min().reset_index(level=0, drop=True)
    feat[f"h_{b}_trend"] = feat[f"h_{b}_last"] - feat[f"h_{b}_mean5"]
feat["h_hw_dev"] = df["hw"] - feat["h_hw_mean5"]
feat["h_wcar_dev"] = df["wcar"] - g["wcar"].shift(1)
feat["h_dist_dev"] = df["distance"] - g["distance"].shift(1)
feat["h_age_x_rest"] = df["age"] * np.log1p(df["days_since_last_race"].astype(float))
feat["h_lodds_vs_now"] = df["lodds"] * 0 + feat["h_lodds_mean3"]  # 過去オッズ(当該の確定オッズは使わない)
feat["h_win_cnt10"] = g["win"].shift(1).groupby(df["horse_id"]).rolling(10, min_periods=1).sum().reset_index(level=0, drop=True)
feat["h_streak_nowin"] = (1 - g["win"].shift(1)).groupby(df["horse_id"]).cumsum() - \
    (1 - g["win"].shift(1)).where(g["win"].shift(1) == 1).groupby(df["horse_id"]).ffill().fillna(0)

# --- B. 騎手・調教師・馬主・コンビ: 日単位で集計し、前日までの累積(同日の別レースを含めない) ---
def day_cum_rate(keys, prefix, prior=20, rate_base=0.08):
    if isinstance(keys, list):
        key = df[keys[0]].astype(str)
        for kk in keys[1:]:
            key = key + "|" + df[kk].astype(str)
    else:
        key = df[keys].astype(str)
    t = pd.DataFrame({"k": key, "d": df["date"], "w": win, "p": df["top3"]})
    a = t.groupby(["k", "d"], sort=True).agg(w=("w", "sum"), p=("p", "sum"), c=("w", "size")).reset_index()
    a[["w", "p", "c"]] = a.groupby("k")[["w", "p", "c"]].cumsum()
    a[["w", "p", "c"]] = a.groupby("k")[["w", "p", "c"]].shift(1)  # 前の開催日まで(その日を含まない)
    # shift(1)は「そのキーの前の行=前の開催日」の累積。同日は1行にまとまっているので同日は含まれない
    m = pd.DataFrame({"k": key, "d": df["date"]}).merge(a, on=["k", "d"], how="left")
    c = m["c"].fillna(0).values
    feat[f"{prefix}_win"] = ((m["w"].fillna(0) + prior * rate_base) / (c + prior)).values
    feat[f"{prefix}_top3"] = ((m["p"].fillna(0) + prior * 0.25) / (c + prior)).values
    feat[f"{prefix}_logn"] = np.log1p(c)

day_cum_rate("jockey_id", "jk")
day_cum_rate("trainer_id", "tr")
day_cum_rate("owner_id", "ow")
day_cum_rate(["jockey_id", "trainer_id"], "jt")
day_cum_rate(["jockey_id", "venue"], "jv")
day_cum_rate(["trainer_id", "venue"], "tv")
day_cum_rate(["jockey_id", "tt"], "jtt")
day_cum_rate(["trainer_id", "dbucket"], "td")
day_cum_rate(["horse_id", "jockey_id"], "hj", prior=3)
day_cum_rate(["horse_id", "venue"], "hv", prior=3)
day_cum_rate(["horse_id", "dbucket"], "hd", prior=3)
day_cum_rate(["jockey_id", "age"], "ja")

# --- C. 文脈・レース内相対 ---
feat["c_hno_ratio"] = df["horse_number"] / fs
feat["c_frame"] = df["frame_number"].astype(float)
feat["c_month"] = df["date"].dt.month.astype(float)
feat["c_dow"] = df["date"].dt.dayofweek.astype(float)
feat["c_rno"] = pd.to_numeric(df["race_number"], errors="coerce")
feat["c_age"] = df["age"].astype(float)
feat["c_wcar_rel"] = df["wcar"] - df.groupby("race_id")["wcar"].transform("mean")
feat["c_hw_rel"] = df["hw"] - df.groupby("race_id")["hw"].transform("mean")
feat["c_age_rel"] = df["age"] - df.groupby("race_id")["age"].transform("mean")
feat["c_wc_abs"] = df["wc"].abs()
feat["c_hw_x_dist"] = df["hw"] / (df["distance"] / 1000)
feat["c_wcar_per_hw"] = df["wcar"] / df["hw"]
feat["c_dist"] = df["distance"]
feat["c_field"] = fs
for b in ["h_rr_mean5", "h_l3z_mean5", "h_tdiff_mean5", "h_early_pos_mean5", "h_prize_l_mean5", "h_top3_mean10"]:
    feat[f"rel_{b}"] = feat[b] - feat[b].groupby(df["race_id"]).transform("mean")
    feat[f"rk_{b}"] = feat[b].groupby(df["race_id"]).rank(pct=True)
feat["field_early_mean"] = feat["h_early_pos_mean5"].groupby(df["race_id"]).transform("mean")
feat["field_front_cnt"] = (feat["h_early_pos_mean3"] < 0.3).groupby(df["race_id"]).transform("sum")

F = pd.DataFrame(feat)
F = F.loc[:, ~F.columns.duplicated()]
print("候補数:", F.shape[1], flush=True)

# --- 市場残差との相関(2019-01〜2024-04-30) ---
sel = (df["date"] >= "2019-01-01") & (df["date"] < "2024-05-01")
inv = 1 / df["odds"].astype(float)
pk = inv / inv.groupby(df["race_id"]).transform("sum")
resid = (win - pk)
cnt = win.groupby(df["race_id"]).transform("sum")
sel &= (cnt == 1)
d = df.loc[sel, "race_id"].values
cur = df[FEATURE_COLS].select_dtypes("number")
rows = []
rid = pd.factorize(d)[0]
r_sel = resid[sel].values


def race_t(x):
    x = pd.Series(x, index=None)
    xm = x - x.groupby(rid).transform("mean")
    xm = xm.fillna(0).values
    s = np.bincount(rid, weights=xm * r_sel)
    t = s.mean() / (s.std(ddof=1) / np.sqrt(len(s)))
    sd = np.sqrt(np.bincount(rid, weights=xm ** 2).mean())
    return t, sd


cur_dm = {c: (cur[c][sel] - cur[c][sel].groupby(rid).transform("mean")).fillna(0).values for c in cur.columns[:40]}
for c in F.columns:
    x = F[c][sel].values.astype(float)
    cov = np.isfinite(x).mean()
    if cov < 0.3:
        rows.append((c, np.nan, cov, np.nan)); continue
    t, sd = race_t(x)
    xs = pd.Series(x)
    xdm = (xs - xs.groupby(rid).transform("mean")).fillna(0).values
    mx = 0.0
    for cc, v in cur_dm.items():
        if v.std() > 0 and xdm.std() > 0:
            mx = max(mx, abs(np.corrcoef(xdm, v)[0, 1]))
    rows.append((c, t, cov, mx))
out = pd.DataFrame(rows, columns=["feature", "t_resid", "coverage", "max_abs_corr_existing"]).sort_values("t_resid", key=abs, ascending=False)
out.to_csv("screen100_result.csv", index=False)
print(out.head(40).to_string())
