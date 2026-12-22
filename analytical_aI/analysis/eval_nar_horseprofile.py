"""NAR T-0土台で、馬ページ由来の特徴量の束(HP_bundle)を、基準Pに足して純貢献を4窓WFで1回だけ判定する。
使い方: nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_horseprofile [--seeds 5] > logs/nohup_nar_horseprofile.out 2>&1 &
  事前登録: memos/WORKLOG.md「血統・馬ページ 事前登録」。判定はeval_nar_screenと同じ(プール差>=+0.0005 かつ 99%CI下限>0 かつ 4窓中3窓以上で正)。
  基準Pの予測は runs/nar_screen/base_w{i}.pkl を再利用(eval_nar_screenと同一の基準・窓・seed)。
特徴量(すべて固定属性か、当該レース日より前の結果だけで作る。同日は除外):
  hp_age_days: レース日-生年月日 / hp_birth_month: 生まれ月 / hp_sale_log: log1p(セリ価格・万円。無ければNaN)
  hp_breeder_excess: 生産者の、過去の(勝ち-1/頭数)の合計/(過去出走数+50)。 hp_breeder_n: log1p(過去出走数)
  hp_area_excess: 産地の同様の値(縮約定数200)。
  生産者・産地は、プロフィール取得済みの馬の出走だけで集計(未取得馬はNaN・集計に入らない)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS, winner_logp

HP_COLS = ["hp_age_days", "hp_birth_month", "hp_sale_log", "hp_breeder_excess", "hp_breeder_n", "hp_area_excess"]

def add_hp(df, nar_ids):
    prof = json.load(open(os.path.join(root, "data/netkeiba_horse_profile.json")))
    hid = df["horse_id"].astype(str)
    pr = lambda k: hid.map(lambda h: (prof.get(h) or {}).get(k))
    bd = pd.to_datetime(pr("birth_date"))
    df["hp_age_days"] = (df["date"] - bd).dt.days.astype(float)
    df["hp_birth_month"] = bd.dt.month.astype(float)
    sp = pd.to_numeric(pr("sale_price_man"), errors="coerce")
    df["hp_sale_log"] = np.log1p(sp)
    n_run = df.groupby("race_id")["race_id"].transform("size")
    ex = (df["rank"] == 1).astype(float) - 1.0 / n_run
    in_nar = df["race_id"].astype(str).isin(nar_ids).values   # 集計はNARのkeibaoddsレースの行だけ(JRAの取得対象は未来の出走で決まるため使わない)
    for key, col, k in (("breeder_id", "breeder", 50.0), ("production_area", "area", 200.0)):
        kv = pr(key)
        t = pd.DataFrame({"k": kv.where(in_nar), "date": df["date"], "ex": ex}).dropna(subset=["k"])
        agg = t.groupby(["k", "date"], sort=True).agg(e=("ex", "sum"), n=("ex", "size")).reset_index()
        cs = agg.groupby("k")[["e", "n"]].cumsum()
        agg["e0"] = cs["e"] - agg["e"]; agg["n0"] = cs["n"] - agg["n"]      # 同日を含まない過去分
        m = pd.DataFrame({"k": kv, "date": df["date"]}).merge(agg[["k", "date", "e0", "n0"]], on=["k", "date"], how="left")
        assert len(m) == len(df)
        df[f"hp_{col}_excess"] = (m["e0"].values / (m["n0"].values + k))
        if col == "breeder":
            df["hp_breeder_n"] = np.log1p(m["n0"].values)
        df.loc[kv.isna().values, [f"hp_{col}_excess"] + (["hp_breeder_n"] if col == "breeder" else [])] = np.nan
    return df

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=10); ap.add_argument("--check", action="store_true"); ap.add_argument("--out", default="runs/nar_hp")
    a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    nar_ids = set(json.load(open(os.path.join(root, 'data/keibaodds_timeseries_nar.json'))))
    df = add_hp(df, nar_ids)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]
    print("被覆(NAR行): " + ", ".join(f"{c}={d[c].notna().mean():.3f}" for c in HP_COLS), flush=True)
    # 関門: 欠損が出走数順に入る(未来の出走で決まる)ため、NAR行のプロフィール欠損が1%未満になるまで評価しない
    bad = []
    for i, (s0, e0) in enumerate(WINS):
        for nm, x in (("train", d[d["date"] < pd.Timestamp(s0)]), ("test", d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))])):
            r = float(x["hp_age_days"].isna().mean()); print(f"  窓{i} {nm} hp_age_days欠損率 {r:.4f}", flush=True)
            if r >= 0.01: bad.append((i, nm, r))
    if bad:
        print("関門NG(欠損率>=1%)。評価しない:", bad, flush=True); sys.exit(3)
    if a.check: return
    seeds = [100 + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, a.out); os.makedirs(out, exist_ok=True)   # 基準も自分で取り直す(runs/nar_screenは他の評価と窓の集合がずれていたことがある)
    b, c = [], []
    for i, (s0, e0) in enumerate(WINS):
        tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
        fb = os.path.join(out, f"base_w{i}.pkl")
        if os.path.exists(fb):
            bb = pd.read_pickle(fb); assert set(bb["race_id"]) == set(te["race_id"]), f"窓{i}: 基準のrace_idが今のテストと不一致。基準を取り直す"
        else:
            bb = P.fit_predict(tr, te, base, seeds, a.workers, "odds_pre"); bb.to_pickle(fb)
        b.append(bb)
        fc = os.path.join(out, f"HP_bundle_w{i}.pkl")
        if os.path.exists(fc): c.append(pd.read_pickle(fc))
        else:
            r = P.fit_predict(tr, te, base + HP_COLS, seeds, a.workers, "odds_pre"); r.to_pickle(fc); c.append(r)
        print(f"  窓{i} done (train {len(tr)}, test {len(te)})", flush=True)
    diffs, per = [], []
    for rb, rc in zip(b, c):
        x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
    allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
    m, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
    ok = m >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
    print(f"HP_bundle: 追加{HP_COLS}\n  プール差 {m:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
    json.dump({"cols": HP_COLS, "mean": m, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, "result_HP_bundle.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
