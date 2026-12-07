"""気象条件 × 馬の属性 の交互作用を、市場の残差(勝ち−市場暗黙勝率)で検定する(段階3。事前登録は memos/WORKLOG.md 20261206)。

使い方(プロジェクトルートで。前提: data/weather_daily_jma_v2.json、data/cache/extra_weather_hourly.pkl、track_bias_features.pkl):
  .venv/bin/python3 -m analytical_aI.analysis.weather_interaction_screen > logs/weather_interaction_20261206.out

検定(1仮説=自由度1): resid ~ 1 + cond_z + attr_z + cond_z*attr_z + 人気帯ダミー + log p_mkt。SEは日付×場クラスタ頑健。
  cond・attr はリーグ内で標準化。検定する係数は交互作用(cond_z*attr_z)。主効果は必ず入れる。
  条件8: 日別4(humidity, temp_max, log1p(precip), wind。=発走後を含む上限・参考) + 時間別4(発走時の気温・湿度・風、発走時までの3時間降水log1p。=実運用可)
  属性9: 牝 / 3歳以下 / 馬体重 / 脚質(過去3走の平均コーナー位置。shift(1)で過去のみ) / 父SS系(サンデーサイレンス系+Sunday Silence系) /
         父ミスプロ系 / 芝 / log距離 / 斤量。 JRA・NARを別に。仮説数=8×9×2=144(分散ゼロで成立しない組は除くが閾値は変えない)。
  有望の基準: Bonferroni 両側α=0.05 → |z|>3.6。有望が出たら、日付で前後二分して後半で同符号かつ|z|>1.96かを併記する。
リーク: 属性は出走表の時点で既知(馬体重は当日朝の発表値=発走前)。resid は確定オッズ基準(既存の track_bias_pace_screen と同じ慣習。ROIの根拠にはしない)。
"""
import json, math, os, sys
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis.track_bias_pace_screen import ols_cluster, pval

Z_THR = 3.6
CONDS = [("d_hum", "日別 湿度"), ("d_tmax", "日別 最高気温"), ("d_rain", "日別 降水(log1p)"), ("d_wind", "日別 風速"),
         ("h_temp", "時間別 発走時気温"), ("h_hum", "時間別 発走時湿度"), ("h_rain3", "時間別 3時間降水(log1p)"), ("h_wind", "時間別 発走時風速")]
ATTRS = [("a_fem", "牝"), ("a_age3", "3歳以下"), ("a_hw", "馬体重"), ("a_style", "脚質(大=後方)"), ("a_ss", "父SS系"),
         ("a_mp", "父ミスプロ系"), ("a_turf", "芝"), ("a_dist", "log距離"), ("a_wc", "斤量")]


def load():
    f = pd.read_pickle(os.path.join(root, "data", "cache", "track_bias_features.pkl"))
    f = f[f["venue"] != "65"].copy()
    f["race_id"] = f["race_id"].astype(str)
    f["horse_number"] = f["horse_number"].astype(int)
    assert not f.duplicated(["race_id", "horse_number"]).any()
    pp = pd.read_pickle(os.path.join(root, "data", "cache", "preprocessed.pkl"))["df"]
    pp = pp[["race_id", "horse_number", "horse_weight", "sire_bloodline", "running_style_score"]].copy()
    pp["race_id"] = pp["race_id"].astype(str); pp["horse_number"] = pp["horse_number"].astype(int)
    n0 = len(f)
    f = f.merge(pp, on=["race_id", "horse_number"], how="left")
    hr = pd.read_pickle(os.path.join(root, "data", "cache", "extra_weather_hourly.pkl"))
    hr["horse_number"] = hr["horse_number"].astype(int)
    f = f.merge(hr[["race_id", "horse_number", "w_temp_post", "w_hum_post", "w_wind_post", "w_p3"]], on=["race_id", "horse_number"], how="left")
    assert len(f) == n0
    # 日別(v2)。NARの日付は race_id(YYYY VV MMDD RR)から
    rid = f["race_id"]
    nar = rid.str[4:6].astype(int) >= 30
    ymd = np.where(nar, rid.str[:4] + rid.str[6:10], f["date"].astype(str))
    w = json.load(open(os.path.join(root, "data", "weather_daily_jma_v2.json")))
    keys = (rid.str[4:6] + "_" + pd.Series(ymd, index=f.index)).values
    cache = {k: w.get(k) for k in set(keys)}
    g = lambda fld: np.array([(cache[k].get(fld) if cache[k] and cache[k].get(fld) is not None else np.nan) for k in keys], float)
    f["d_hum"] = g("humidity"); f["d_tmax"] = g("temp_max"); f["d_rain"] = np.log1p(g("precip")); f["d_wind"] = g("wind_speed")
    f["h_temp"] = f["w_temp_post"]; f["h_hum"] = f["w_hum_post"]; f["h_rain3"] = np.log1p(f["w_p3"]); f["h_wind"] = f["w_wind_post"]
    # 属性
    f["a_fem"] = (f["sex"] == "牝").astype(float)
    f["a_age3"] = (f["age"] <= 3).astype(float)
    f["a_hw"] = f["horse_weight"]
    f["a_style"] = f["running_style_score"]
    f["a_ss"] = f["sire_bloodline"].isin(["サンデーサイレンス系", "Sunday Silence系"]).astype(float).where(f["sire_bloodline"].notna())
    f["a_mp"] = (f["sire_bloodline"] == "Mr. Prospector系").astype(float).where(f["sire_bloodline"].notna())
    f["a_turf"] = (f["track_type"] == "芝").astype(float)
    f["a_dist"] = np.log(f["distance"])
    f["a_wc"] = f["weight_carried"]
    return f


def cell(sub, c, a):
    s = sub.dropna(subset=[c, a, "resid", "p_mkt", "band"])
    if len(s) < 3000:
        return None
    cs, as_ = s[c].values, s[a].values
    if cs.std() == 0 or as_.std() == 0:
        return None
    cz = (cs - cs.mean()) / cs.std(); az = (as_ - as_.mean()) / as_.std()
    Xb = pd.get_dummies(s["band"].astype(str), drop_first=True).astype(float).values
    X = np.column_stack([np.ones(len(s)), cz * az, cz, az, Xb, np.log(s["p_mkt"].values)])
    b, se = ols_cluster(s["resid"].values, X, s["cl"])
    return {"N": len(s), "beta_pt": b[1] * 100, "se_pt": se[1] * 100, "z": b[1] / se[1]}


def main():
    f = load()
    print("行数", len(f), "リーグ別", f["league"].value_counts().to_dict())
    rows = []
    for lg in ("JRA", "NAR"):
        sub = f[f["league"] == lg]
        for c, cn in CONDS:
            for a, an in ATTRS:
                r = cell(sub, c, a)
                if r is None:
                    rows.append({"league": lg, "cond": cn, "attr": an, "N": 0, "beta_pt": np.nan, "se_pt": np.nan, "z": np.nan}); continue
                rows.append({"league": lg, "cond": cn, "attr": an, **r})
    df = pd.DataFrame(rows)
    ok = df.dropna(subset=["z"])
    print(f"仮説 {len(df)}、成立 {len(ok)}、閾値 |z|>{Z_THR}、帰無での期待超過数 {len(ok) * pval(Z_THR):.3f}")
    print(f"|z|>{Z_THR}: {(ok.z.abs() > Z_THR).sum()}、|z|>3: {(ok.z.abs() > 3).sum()}、|z|>2: {(ok.z.abs() > 2).sum()} (帰無の期待 {len(ok) * pval(2):.1f})")
    pd.set_option("display.width", 200)
    print(ok.reindex(ok.z.abs().sort_values(ascending=False).index).head(20).round(3).to_string(index=False))
    for lg in ("JRA", "NAR"):
        print(f"\n[{lg}] z 行列(行=条件、列=属性)")
        print(ok[ok.league == lg].pivot(index="cond", columns="attr", values="z").round(2).to_string())
    # 有望の前後二分
    hits = ok[ok.z.abs() > Z_THR]
    for _, h in hits.iterrows():
        sub = f[f["league"] == h.league]
        cn = [k for k, v in CONDS if v == h.cond][0]; an = [k for k, v in ATTRS if v == h.attr][0]
        med = sub["date"].astype(str).median() if False else sorted(sub["date"].astype(str).unique())[len(sub["date"].astype(str).unique()) // 2]
        e = cell(sub[sub["date"].astype(str) < med], cn, an); l = cell(sub[sub["date"].astype(str) >= med], cn, an)
        print("\n有望:", h.league, h.cond, h.attr, "前半", e, "後半", l)
    df.to_csv(os.path.join(root, "logs", "weather_interaction_cells.csv"), index=False)


if __name__ == "__main__":
    main()
