"""
トラックバイアス・展開(脚質×ペース)の指標を作り、市場残差で検定する。

残差 = 勝ち(0/1) − 市場暗黙勝率(確定単勝オッズの逆数を、レース内で正規化)。
指標は「その馬の、そのレース発走前に確定している情報だけ」から作る(リーク検査は下の assert)。

指標(馬ごと。すべて発走前情報のみ):
  in_sd / front_sd  : 同日・同場・同トラック(芝/ダ)で、その馬より先の番号に終わったレース(rno小)の
                      3着内の「内枠(frame<=4)率」「4角の前寄り度」の偏り(実績 − 出走馬全体の平均)。
                      馬ごとに符号を掛ける(内枠の馬は in_sd、前寄りの馬は front_sd)。2レース以上必要。
  in_7d / front_7d  : 同場・同トラックで、直前7暦日(日付 < 当日)のレースの同じ偏り。3レース以上必要。
  style             : 馬の過去の脚質(直近5走の4角位置を0(先頭)〜1(最後方)に正規化した平均)の主効果。
  pace              : 前寄り型(style<=0.25)の馬について、同レースの他の前寄り型の頭数(- を掛けて符号を揃える)。
  leak_front (陽性対照): 同日の偏りに「そのレース自身の3着内」を含めたもの。リーク検出力の確認用。
                         ここで|z|が大きく出ることを期待する。実運用の指標ではない。

前提:
  - 脚質は、馬の過去レース(日付 < 当日)だけから作る。当日の結果は使わない
  - 4角の通過順位は corner_passing の末尾(cp_last)。cp_last が4角であることは check_cp_last() で検査する
  - 同日の先行レースは、rno が小さいもの(発走前に確定しているとみなす)
  - 同レースの他馬の結果・当該レースの上がり・ラップ・タイムは、指標の作成に使わない

検定:
  - 層: 芝/ダ × JRA/NAR(ばんえい65は除外)。人気帯(p_mkt: <3%, 3-8%, 8-20%, >20%)と log(p_mkt) を制御
  - 回帰: resid ~ x(標準化) + 人気帯ダミー + log p_mkt。SE は (日付×場) でクラスタ頑健
  - 効果は勝率pt(×100)、検出力は MDE ≈ 2.8×SE(80%, α=0.05)
  - 多重検定: 5指標×4層 = 20セル。Bonferroni の|z|閾値は約3.23
  - 偏りの指標と人気の関係(x の四分位ごとの平均 p_mkt)も出し、交絡を見る

実行: .venv/bin/python3 -m analytical_aI.analysis.track_bias_pace_screen
前提データ: data/cache/track_bias_rows.pkl (build_track_bias_rows.py で作成)
"""
import json, math, os, re, sys
from collections import defaultdict, deque
from datetime import datetime, timedelta
import numpy as np
import pandas as pd

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ROWS = os.path.join(ROOT, "data", "cache", "track_bias_rows.pkl")
RAW = os.path.join(ROOT, "functions", "scrape", "raceData")
FRONT_T = 0.25  # 前寄り型の閾値(4角の正規化位置)
MIN_SD, MIN_7D = 2, 3


def load():
    df = pd.read_pickle(ROWS)
    df = df[df["venue"] != "65"].copy()
    # NAR の race_id は YYYY VV MMDD RR を含む。race_dates.json と食い違う行は race_id 側を採る(手元データの落とし穴)
    nar = df["venue"].astype(int) >= 30
    fixed = df["race_id"].str[:4] + df["race_id"].str[6:10]
    mism = nar & (df["date"] != fixed)
    print("[日付] NAR で race_dates と race_id のMMDDが食い違うレース:", df.loc[mism, "race_id"].nunique())
    df.loc[mism, "date"] = fixed[mism]
    rmin = df.groupby("race_id")["time"].min()
    keep = rmin[rmin <= 160].index  # 障害除外(既存スクリーンと同じ)
    df = df[df["race_id"].isin(keep) & df["track_type"].notna()]
    df = df[df["odds"].notna() & (df["odds"] > 0)].copy()  # 出走馬のみ(取消・除外は除く)
    rk = df["rank"].copy()
    m = rk.isna() & df["rank_raw"].str.match(r"^\d+\(降\)")
    rk[m] = df.loc[m, "rank_raw"].str.extract(r"^(\d+)")[0].astype(float)
    df["rk"] = rk
    df["win"] = (df["rk"] == 1).astype(int)
    df["n"] = df.groupby("race_id")["horse_id"].transform("size")
    inv = 1.0 / df["odds"]
    df["p_mkt"] = inv / inv.groupby(df["race_id"]).transform("sum")
    df["resid"] = df["win"] - df["p_mkt"]
    ok = (df["n_corner"] >= 2) & df["cp_last"].notna() & (df["n"] >= 2)
    df["pos"] = np.where(ok, ((df["cp_last"] - 1) / (df["n"] - 1)).clip(0, 1), np.nan)
    df["inside"] = (df["frame_number"] <= 4).astype(int)
    df["league"] = np.where(df["venue"].astype(int) <= 10, "JRA", "NAR")
    df["band"] = pd.cut(df["p_mkt"], [0, .03, .08, .2, 1.0], labels=["<3%", "3-8%", "8-20%", ">20%"])
    df["cl"] = df["date"] + "_" + df["venue"]
    df = df.reset_index(drop=True)
    return df


def parse_c4(c4):
    """corner_positions の c4 文字列 -> {馬番: 4角順位}。同着(丸括弧)は、グループの先頭の順位を全員に与える。"""
    pos, p = {}, 1
    for g, single in re.findall(r"\(([\d,]+)\)|(\d+)", c4.replace("*", "")):
        if g:
            mem = [int(t) for t in g.split(",")]
            for h in mem:
                pos[h] = p
            p += len(mem)
        else:
            pos[int(single)] = p
            p += 1
    return pos


def check_cp_last(sample=300):
    """cp_last(corner_passing末尾)が4角の順位と一致するかを、corner_positions の c4 文字列で検査する。"""
    files = sorted(os.listdir(RAW))
    rng = np.random.default_rng(0)
    pick = rng.choice(len(files), size=min(sample, len(files)), replace=False)
    tot = ok = 0
    for i in pick:
        d = json.load(open(os.path.join(RAW, files[i]), encoding="utf-8"))
        c4 = ((d.get("race_info") or {}).get("corner_positions") or {}).get("c4")
        if not c4:
            continue
        pos = parse_c4(c4)
        for h in d["horses"]:
            cp = h.get("corner_passing") or []
            if not cp or not isinstance(h.get("horse_number"), int) or h["horse_number"] not in pos:
                continue
            tot += 1
            ok += int(pos[h["horse_number"]] == cp[-1])
    return ok, tot


def build_features(df):
    """日付順に処理。指標は必ず「過去の日付」または「同日で rno が小さいレース」だけから作る。"""
    hist = defaultdict(lambda: deque(maxlen=5))  # horse_id -> (date_str, pos)
    recent = defaultdict(deque)  # (venue, track) -> (date_dt, B_in, B_front), 過去日のみ
    out = {}
    nass = {"sd_src_rno_violation": 0, "recent_src_date_violation": 0, "hist_date_violation": 0,
            "self_in_src": 0}
    for date, dg in df.groupby("date", sort=True):
        dt = datetime.strptime(date, "%Y%m%d")
        sd = defaultdict(list)  # (venue, track) -> [(rno, B_in, B_front)] 同日の先行レース
        dg = dg.sort_values(["venue", "track_type", "rno"])
        for rid, rg in dg.groupby("race_id", sort=False):
            key = (rg["venue"].iloc[0], rg["track_type"].iloc[0])
            rno = int(rg["rno"].iloc[0])
            # 脚質(過去日のみ)
            styles = []
            for h in rg["horse_id"]:
                hh = hist.get(h)
                if hh and len(hh) >= 2:
                    assert all(d_ < date for d_, _ in hh)  # リーク検査
                    styles.append(np.mean([p for _, p in hh]))
                else:
                    styles.append(np.nan)
            s = np.array(styles)
            front = (s <= FRONT_T)
            nfront = np.nansum(front)
            n_front_others = nfront - np.where(np.isnan(s), 0, front.astype(int))
            # 同日の先行レース
            sdl = [x for x in sd[key] if not np.isnan(x[1])]
            assert all(x[0] < rno for x in sd[key])  # 同日の先行レースは rno が小さいものだけ
            b_in_sd = np.mean([x[1] for x in sdl]) if len(sdl) >= MIN_SD else np.nan
            bf_sd_list = [x[2] for x in sd[key] if not np.isnan(x[2])]
            b_front_sd = np.mean(bf_sd_list) if len(bf_sd_list) >= MIN_SD else np.nan
            # 直近7暦日(過去日のみ)
            rl = [x for x in recent[key] if 1 <= (dt - x[0]).days <= 7]
            nb = [x[1] for x in rl if not np.isnan(x[1])]
            b_in_7d = np.mean(nb) if len(nb) >= MIN_7D else np.nan
            nf = [x[2] for x in rl if not np.isnan(x[2])]
            b_front_7d = np.mean(nf) if len(nf) >= MIN_7D else np.nan
            # 陽性対照: 同日の偏りに、そのレース自身の結果を含める(リーク。実運用では使わない)
            # 当該レースのサマリ
            top = rg[rg["rk"].isin([1, 2, 3])]
            b_in_race = (top["inside"].mean() - rg["inside"].mean()) if len(top) else np.nan
            pos_all = rg["pos"]
            b_front_race = (pos_all.mean() - top["pos"].mean()) if (len(top) and top["pos"].notna().any()) else np.nan
            leak_front = np.mean(bf_sd_list + [b_front_race]) if (bf_sd_list and not np.isnan(b_front_race)) else np.nan
            for j, idx in enumerate(rg.index):
                fr = bool(front[j]) if not np.isnan(s[j]) else False
                inside = rg.at[idx, "inside"]
                o = {
                    "style_pos": s[j],
                    "front_flag": float(fr) if not np.isnan(s[j]) else np.nan,
                    "n_front_others": float(n_front_others[j]) if not np.isnan(s[j]) else np.nan,
                    "x_in_sd": b_in_sd * (2 * inside - 1) if not np.isnan(b_in_sd) else np.nan,
                    "x_front_sd": b_front_sd * (0.5 - s[j]) if (not np.isnan(b_front_sd) and not np.isnan(s[j])) else np.nan,
                    "x_in_7d": b_in_7d * (2 * inside - 1) if not np.isnan(b_in_7d) else np.nan,
                    "x_front_7d": b_front_7d * (0.5 - s[j]) if (not np.isnan(b_front_7d) and not np.isnan(s[j])) else np.nan,
                    "x_style": 0.5 - s[j] if not np.isnan(s[j]) else np.nan,
                    "x_leak_front": (leak_front * (0.5 - s[j])) if (not np.isnan(leak_front) and not np.isnan(s[j])) else np.nan,
                    "x_leak_own": (0.5 - rg.at[idx, "pos"]) if not np.isnan(rg.at[idx, "pos"]) else np.nan,
                }
                # 展開: 前寄り型だけ。同レースの他の前寄り型が多いほど不利になる仮説(符号は -頭数)。他の馬はNaN
                o["x_pace"] = -o["n_front_others"] if fr else np.nan
                out[idx] = o
            # 同日のサマリ(このレースより後のレースだけが使う)
            sd[key].append((rno, b_in_race, b_front_race))
        # 日付終了後に、過去日の情報として登録(当日の結果を当日の指標に混ぜない)
        for key, lst in sd.items():
            for rno, bi, bf in lst:
                recent[key].append((dt, bi, bf))
            while recent[key] and (dt - recent[key][0][0]).days > 7:
                recent[key].popleft()
        for idx, h, p in zip(dg.index, dg["horse_id"], dg["pos"]):
            if not np.isnan(p):
                hist[h].append((date, p))
    feats = pd.DataFrame.from_dict(out, orient="index")
    return df.join(feats)


def ols_cluster(y, X, cl):
    XtX_inv = np.linalg.pinv(X.T @ X)
    b = XtX_inv @ X.T @ y
    e = y - X @ b
    S = pd.DataFrame(X * e[:, None]).groupby(cl.values).sum().values
    G, n, k = S.shape[0], X.shape[0], X.shape[1]
    V = XtX_inv @ (S.T @ S) @ XtX_inv * (G / (G - 1)) * ((n - 1) / (n - k))
    return b, np.sqrt(np.diag(V))


def pval(z):
    return math.erfc(abs(z) / math.sqrt(2))


CONTROLS = {"x_in_sd": ["inside"], "x_in_7d": ["inside"], "x_front_sd": ["x_style"], "x_front_7d": ["x_style"],
            "x_style": [], "x_pace": ["x_style"], "x_leak_front": ["x_style"], "x_leak_own": []}


def regress(sub, x):
    ctrl = CONTROLS.get(x, [])
    sub = sub.dropna(subset=[x, "resid", "band", "p_mkt"] + ctrl)
    if len(sub) < 3000:
        return None
    xs = sub[x].values
    sd = xs.std()
    if sd == 0:
        return None
    Xb = pd.get_dummies(sub["band"].astype(str), drop_first=True).astype(float).values
    C = sub[ctrl].values.astype(float) if ctrl else np.zeros((len(sub), 0))
    X = np.column_stack([np.ones(len(sub)), xs / sd, Xb, np.log(sub["p_mkt"].values), C])
    b, se = ols_cluster(sub["resid"].values, X, sub["cl"])
    beta_pt = b[1] * 100
    se_pt = se[1] * 100
    z = b[1] / se[1]
    return {"N": len(sub), "xsd": sd, "beta_pt_per_sd": beta_pt, "se_pt": se_pt, "z": z,
            "p": pval(z), "MDE_pt": 2.8 * se_pt, "n_races": sub["race_id"].nunique(),
            "n_clusters": sub["cl"].nunique()}


def bins_table(sub, x):
    sub = sub.dropna(subset=[x, "resid"]).copy()
    if len(sub) < 3000:
        return None
    sub["q"] = pd.qcut(sub[x].rank(method="first"), 5, labels=["Q1低", "Q2", "Q3", "Q4", "Q5高"])
    rows = []
    for q, g in sub.groupby("q", observed=True):
        dev = g["resid"] - g["resid"].mean()
        se = np.sqrt((dev.groupby(g["cl"]).sum() ** 2).sum()) / len(g)
        rows.append({"bin": q, "N": len(g), "resid_pt": g["resid"].mean() * 100, "se_pt": se * 100,
                     "mean_p_mkt_pct": g["p_mkt"].mean() * 100, "win_pct": g["win"].mean() * 100})
    return pd.DataFrame(rows)


def main():
    ok, tot = check_cp_last()
    print(f"[検査] cp_last(corner_passing末尾)=4角の一致: {ok}/{tot}")
    df = load()
    print("[行数] 馬行", len(df), "レース", df["race_id"].nunique(), "日付", df["date"].min(), "〜", df["date"].max())
    f = build_features(df)
    # 陽性対照の確認: 当日の結果を含む指標は、その馬の勝ちを強く予測するはず
    f.to_pickle(os.path.join(ROOT, "data", "cache", "track_bias_features.pkl"))
    indicators = ["x_in_sd", "x_front_sd", "x_in_7d", "x_front_7d", "x_style", "x_pace"]
    control = ["x_leak_front", "x_leak_own"]
    pd.set_option("display.width", 220)
    print("\n=== 指標の被覆率(欠損でない馬の割合) ===")
    print(f[indicators + control].notna().mean().round(3).to_string())
    print("前寄り型(style<=0.25)の割合:", round(f["front_flag"].mean(), 3), " 脚質不明:", round(f["style_pos"].isna().mean(), 3))

    print("\n=== 回帰(層別): 残差 = a + b*x_std + 人気帯 + log p_mkt, SE は (日付×場) クラスタ ===")
    rows = []
    for league in ["JRA", "NAR"]:
        for surf in ["芝", "ダ"]:
            sub = f[(f["league"] == league) & (f["track_type"] == surf)]
            for x in indicators + control:
                r = regress(sub, x)
                if r:
                    rows.append({"league": league, "surf": surf, "x": x, **r})
    res = pd.DataFrame(rows)
    print(res[["league", "surf", "x", "N", "n_clusters", "xsd", "beta_pt_per_sd", "se_pt", "z", "MDE_pt"]]
          .round(3).to_string(index=False))
    print(f"Bonferroni(20セル) |z|閾値 ≈ 3.23。最大|z|(指標のみ) = {res[res.x.isin(indicators)]['z'].abs().max():.2f}")

    print("\n=== 指標の4分位ではなく5分位ごとの残差(pt) と平均人気(p_mkt%) : JRA/NAR×芝/ダ ===")
    for league in ["JRA", "NAR"]:
        for surf in ["芝", "ダ"]:
            sub = f[(f["league"] == league) & (f["track_type"] == surf)]
            for x in ["x_in_sd", "x_front_sd", "x_style"]:
                t = bins_table(sub, x)
                if t is not None:
                    print(f"\n[{league} {surf}] {x}")
                    print(t.round(2).to_string(index=False))

    print("\n=== 主効果: 内枠(frame<=4)・前寄り型の平均残差(pt) ===")
    for (lg, sf), g in f.groupby(["league", "track_type"]):
        a = g.groupby("inside")["resid"].agg(["size", "mean"]); b = g.dropna(subset=["front_flag"]).groupby("front_flag")["resid"].agg(["size", "mean"])
        print(f"{lg} {sf}: 外枠 {a.loc[0,'mean']*100:+.2f}pt (N={int(a.loc[0,'size'])}) / 内枠 {a.loc[1,'mean']*100:+.2f}pt (N={int(a.loc[1,'size'])})"
              f" | 非前寄り {b.loc[0.0,'mean']*100:+.2f}pt / 前寄り {b.loc[1.0,'mean']*100:+.2f}pt")

    print("\n=== 人気帯ごとの平均残差(市場の基準。FLBの有無) ===")
    print(f.groupby(["league", "track_type", "band"], observed=True)["resid"].agg(["size", "mean"])
          .assign(mean_pt=lambda t: t["mean"] * 100).round(2).to_string())


if __name__ == "__main__":
    main()
