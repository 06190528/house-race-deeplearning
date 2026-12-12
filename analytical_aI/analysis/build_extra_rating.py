"""対戦相手を調整した馬のレーティング(束R)と、距離・休み明けの「変わり身」(束V)の列を作り、data/cache/extra_rating.pkl に保存する。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_rating [--tune]   (--tune: 2022-05〜2024-05でK0,N0を選ぶだけ。決めた値は事前登録に書く)
事前登録: memos/prereg_rating.md(定義・パラメータは固定、結果を見て変えない)。キーは (race_id, horse_number)。
定義(すべて「そのレース日より前」の結果だけ。1日分を処理してから更新=同日・同一レースの他馬の結果は入らない。オッズは使わない):
  レーティング r[プール, 馬] (プール=リーグ(JRA/NAR)×面(芝/ダ))。レース内の成績 y = -clip(勝ち馬とのタイム差/(距離km) - 0.0625*(斤量-レース平均斤量), 0, 3.0)、レース内で平均を引く。
  期待 e = r - レース平均r。更新 r += K*(y_centered - e)、K = K0/(1+n/N0)(n=そのプールでの出走数)。新馬は0。
束R: rt(出走前レーティング) rt_rel(レース内相対) rt_n(log1p 出走数) rt_chg(前回の更新量) opp_ahead5(直近5走で先着された相手の「今日時点の」レーティング平均) opp_behind5(先着した相手) opp_all5(全相手)
束V: rt_dist_off(今回の距離帯での、レーティング予測との残差の縮約平均) rt_dist_n(その距離帯の出走数) tataki(休み明け(90日以上)から何戦目か、0=休み明け初戦、最大5) prev_gap_log(前走の前の間隔 log1p日)
"""
import argparse, os, sys, time
import numpy as np, pandas as pd
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
from analytical_aI.data.rating_features import K0, N0, CAP, KG, LAYOFF, SHR, BANDS, prep, run  # noqa: E402


def load():
    import pickle
    df = pickle.load(open(os.path.join(root, "data/cache/preprocessed.pkl"), "rb"))["df"]
    df = df[["race_id", "horse_id", "horse_number", "date", "rank", "time", "distance", "track_type", "weight_carried"]].copy()
    df["race_id"] = df["race_id"].astype(str); df["horse_number"] = df["horse_number"].astype(int)
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    return df


def tune_score(nll_rows):
    best = None
    for a in (0.5, 1, 2, 4, 8):
        s = np.mean([-(a * w - np.log(np.exp(a * r).sum())) for w, r in nll_rows])
        best = s if best is None or s < best else best
    return best


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--tune", action="store_true"); a = ap.parse_args()
    df = load()
    if a.tune:
        lo, hi = np.datetime64("2022-05-01", "D").astype(np.int64), np.datetime64("2024-05-01", "D").astype(np.int64)
        for k0 in (0.05, 0.1, 0.2, 0.4):
            for n0 in (2.0, 6.0):
                t0 = time.time(); _, rows = run(df[df["date"] < "2024-05-01"].reset_index(drop=True), k0, n0, want_feat=False, tune_range=(lo, hi))
                print(f"K0={k0} N0={n0}: 勝ち馬NLL(softmax(a*r)、aを最良) {tune_score(rows):.5f} (レース {len(rows)}) {time.time()-t0:.0f}s", flush=True)
        sys.exit(0)
    K0 = float(os.environ.get("RT_K0", K0)); N0 = float(os.environ.get("RT_N0", N0))
    out, _ = run(df, K0, N0)
    o = pd.DataFrame(out); o.insert(0, "horse_number", df["horse_number"].values); o.insert(0, "race_id", df["race_id"].values)
    assert not o.duplicated(["race_id", "horse_number"]).any()
    o.to_pickle(os.path.join(root, "data/cache/extra_rating.pkl")); print("保存", o.shape, o.notna().mean().round(3).to_dict())
