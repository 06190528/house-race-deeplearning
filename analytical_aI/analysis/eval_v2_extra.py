"""eval_v2 の固定土台を変えずに、追加の特徴量列(data/cache/extra_<名前>.pkl)をmergeして評価するラッパー。

使い方(プロジェクトルートで):
  # 追加列の作成(各1回):  extra_*.pkl は (race_id, horse_number) キー + 追加列
  .venv/bin/python3 -m analytical_aI.analysis.eval_v2_extra build trackbias   # track_bias_features.pkl から
  .venv/bin/python3 -m analytical_aI.analysis.eval_v2_extra build cross       # keibaodds_cross.pkl から(parse_keibaodds_cross.py を先に実行)
  .venv/bin/python3 -m analytical_aI.analysis.eval_v2_extra build course      # 開催回・日次・場替わり・遠征(loaderのキャッシュから)
  # 評価(eval_v2 run と同じ。基準は runs/resid_nofill):
  .venv/bin/python3 -m analytical_aI.analysis.eval_v2_extra run --extra trackbias --cols x_in_7d \
        --out runs/x_trackbias_in7d --seeds 5 --seed-base 100 --workers 4
  .venv/bin/python3 -m analytical_aI.analysis.eval_v2 compare --base runs/resid_nofill --cand runs/x_trackbias_in7d
  # 複数の追加ファイルを使う時は --extra a b (列は --cols にすべて列挙)

注意:
  - eval_v2.py / preprocessor.py / feature_engineering.py は編集しない。loaderの戻り値に列を足すだけ。
  - merge後に「行数不変・キー一意・行順不変」を assert する(compareがレース集合の違いで落ちる/重みが黙って変わるのを防ぐ)。
  - 追加列はキャッシュ(preprocessed.pkl)に書かない。
"""
import argparse, os, sys
import numpy as np, pandas as pd

root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
CACHE = os.path.join(root, "data", "cache")


def extra_path(name):
    return os.path.join(CACHE, f"extra_{name}.pkl")


def build_trackbias():
    f = pd.read_pickle(os.path.join(CACHE, "track_bias_features.pkl"))
    # x_leak_front / x_leak_own は陽性対照(当該レース自身の結果を含む=リーク)。絶対に含めない
    cols = ["x_in_sd", "x_front_sd", "x_in_7d", "x_front_7d", "x_style", "x_pace"]
    o = f[["race_id", "horse_number"] + cols].copy()
    o["horse_number"] = o["horse_number"].astype(int)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(extra_path("trackbias"))
    print("保存", extra_path("trackbias"), o.shape)


def build_cross():
    """keibaodds_cross.pkl(parse_keibaodds_cross.py)の券種間の歪み。最後のclockが発走10分前より古いレースはNaN(古い時点の値を使わない)。"""
    f = pd.read_pickle(os.path.join(root, "data", "keibaodds_cross.pkl"))
    cols = ["lr_huku", "lr_umaren", "lr_wide", "lr_umatan", "lr_trio"]
    o = f[["race_id", "horse_number", "snap_min_before"] + cols].copy()
    stale = o["snap_min_before"] > 10
    o.loc[stale, cols] = np.nan
    print("古い時点(>10分前)でNaN化したレース割合:", round(o.loc[stale, "race_id"].nunique() / o["race_id"].nunique(), 4))
    o = o.drop(columns="snap_min_before")
    o["horse_number"] = o["horse_number"].astype(int)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(extra_path("cross"))
    print("保存", extra_path("cross"), o.shape)


def build_course():
    """課題3: 開催回・日次(JRAのrace_id 6〜9桁)、場替わり、遠征(調教師の所属地域の推定。過去日のみの累積)。
    コース固定表(直線長・高低差)は、JRAでは venue_code×track_type×distance で決まるので新情報にならず作らない。
    列: kai, nichi (JRAのみ。NARはNaN) / venue_changed (前走と場が違う。初出走はNaN) /
        trainer_east_share (その調教師の過去の 東京・中山 出走 / (東京・中山+京都・阪神)。過去20走未満はNaN) /
        trip_cross (今回が東京・中山か京都・阪神の時だけ。調教師の所属(share>=.5=東)と開催地の東西が違えば1、同じなら0。ローカル場はNaN)
    リーク: すべて race_id/日付/過去の出走だけ。同日の出走は累積に入れない(cum - 当日分)。"""
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    d = df[["race_id", "horse_number", "horse_id", "trainer_id", "date"]].copy()
    d["horse_number"] = d["horse_number"].astype(int)
    d["ven"] = d["race_id"].str[4:6].astype(int)
    jra = d["ven"] <= 10
    d["kai"] = np.where(jra, d["race_id"].str[6:8].astype(int), np.nan)
    d["nichi"] = np.where(jra, d["race_id"].str[8:10].astype(int), np.nan)
    # 場替わり: 馬ごとに (date, race_id) 順で前走の場コードと比較
    d = d.sort_values(["date", "race_id"], kind="stable")
    prev = d.groupby("horse_id")["ven"].shift(1)
    d["venue_changed"] = np.where(prev.isna(), np.nan, (prev != d["ven"]).astype(float))
    # 調教師の所属地域: 日単位の累積から当日分を引く(過去日のみ)
    east = d["ven"].isin([5, 6]).astype(int); west = d["ven"].isin([8, 9]).astype(int)
    g = pd.DataFrame({"trainer_id": d["trainer_id"].values, "date": d["date"].values, "e": east.values, "w": west.values})
    day = g.groupby(["trainer_id", "date"], sort=True)[["e", "w"]].sum().reset_index()
    day[["ce", "cw"]] = day.groupby("trainer_id")[["e", "w"]].cumsum().values
    day["ce"] -= day["e"]; day["cw"] -= day["w"]
    g = g.merge(day[["trainer_id", "date", "ce", "cw"]], on=["trainer_id", "date"], how="left")
    tot = (g["ce"] + g["cw"]).values
    share = np.where(tot >= 20, g["ce"].values / np.maximum(tot, 1), np.nan)
    d["trainer_east_share"] = share
    cur_east = d["ven"].isin([5, 6]).values; cur_west = d["ven"].isin([8, 9]).values
    home_east = share >= 0.5
    tc = np.where(cur_east | cur_west, np.where(np.isnan(share), np.nan, (home_east != cur_east).astype(float)), np.nan)
    d["trip_cross"] = tc
    o = d[["race_id", "horse_number", "kai", "nichi", "venue_changed", "trainer_east_share", "trip_cross"]].copy()
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(extra_path("course"))
    print("保存", extra_path("course"), o.shape)
    print(o.describe().T.to_string())


def merged_loader(names, cols):
    from analytical_aI.data import loader as L
    orig = L.load_and_preprocess_data

    def patched(*a, **k):
        df, meta = orig(*a, **k)
        n0 = len(df)
        keyidx = df[["race_id", "horse_number"]].copy()
        keyidx["horse_number"] = keyidx["horse_number"].astype(int)
        assert not keyidx.duplicated().any(), "元データのキーが一意でない"
        order = df["race_id"].values.copy()
        for nm in names:
            ex = pd.read_pickle(extra_path(nm))
            ex["horse_number"] = ex["horse_number"].astype(int)
            assert not ex.duplicated(["race_id", "horse_number"]).any(), f"{nm}: キー重複"
            use = [c for c in ex.columns if c in cols]
            m = keyidx.merge(ex[["race_id", "horse_number"] + use], on=["race_id", "horse_number"], how="left")
            assert len(m) == n0
            for c in use:
                df[c] = m[c].values
        assert len(df) == n0 and (df["race_id"].values == order).all()
        missing = [c for c in cols if c not in df.columns]
        assert not missing, f"追加列が見つからない: {missing}"
        for c in cols:
            print(f"[extra] {c}: 非欠損率 {df[c].notna().mean():.3f}", flush=True)
        return df, meta
    L.load_and_preprocess_data = patched


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build"); b.add_argument("name", choices=["trackbias", "cross", "course"])
    r = sub.add_parser("run")
    r.add_argument("--extra", nargs="+", required=True)
    r.add_argument("--cols", nargs="+", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--seeds", type=int, default=5)
    r.add_argument("--seed-base", type=int, default=100)
    r.add_argument("--workers", type=int, default=4)
    r.add_argument("--holdout", action="store_true")
    a = ap.parse_args()
    if a.cmd == "build":
        {"trackbias": build_trackbias, "cross": build_cross, "course": build_course}[a.name]()
        return
    merged_loader(a.extra, set(a.cols))
    from analytical_aI.analysis import eval_v2 as E
    ns = argparse.Namespace(out=a.out, seeds=a.seeds, seed_base=a.seed_base, workers=a.workers,
                            exclude=[], include=a.cols, holdout=a.holdout, objective="resid")
    E.cmd_run(ns)


if __name__ == "__main__":
    main()
