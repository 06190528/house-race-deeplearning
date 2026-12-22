"""NAR T-0(最後のclock)オッズ土台で、特徴量グループを1つずつ足して、基準Pとの純貢献を4窓WFで判定する。
使い方: nohup .venv/bin/python3 -m analytical_aI.analysis.eval_nar_screen [--groups G1,G2 ...] [--seeds 5] > logs/nohup_nar_screen.out 2>&1 &
  基準P=FEATURE_COLS(avg_odds,popularity_change除く)+T-0土台。各窓の基準予測は runs/nar_screen_v2/base_w{i}.pkl にキャッシュ。
  判定(事前登録): プール(4窓)の「候補−基準」勝ち馬log p差の平均>=+0.0005 かつ99%CI下限>0 かつ4窓中3窓以上で正。
  結果は runs/nar_screen_v2/result_<group>.json と標準出力。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P

GROUPS = {
 "G1_trainer": ["trainer_win_rate_expanding", "trainer_win_rate_expanding_relative"],
 "G2_horse_record": ["horse_win_rate_expanding", "horse_win_rate_expanding_relative", "horse_place_rate_expanding", "horse_career_count"],
 "G3_rest": ["days_since_last_race", "days_since_last_race_relative"],
 "G4_jockey_ctx": ["jockey_venue_win_rate", "jockey_venue_win_rate_relative", "jockey_recent_win_rate", "jockey_recent_win_rate_relative"],
 "G5_frame": ["frame_number", "frame_track_win_rate", "frame_track_win_rate_relative", "frame_course_win_rate", "frame_course_win_rate_relative"],
 "G6_speed": ["prev_speed_index_expanding", "prev_speed_index_expanding_relative"],
 "G7_dist_aff": ["trainer_distance_win_rate", "trainer_distance_win_rate_relative", "jockey_distance_win_rate", "jockey_distance_win_rate_relative"],
 "G8_class": ["class_uplift", "horse_quality_win_rate", "horse_avg_race_level", "horse_quality_win_rate_relative"],
 "G9_race": ["field_size", "distance", "race_number"],
 "G10_style": ["running_style_score", "corner_chase_expanding", "past_pci", "pci_diff"],
 "G11_jockey_chg": ["jockey_changed", "jockey_change_upgrade"],
 "G12_wtrend": ["horse_weight_trend", "horse_weight_trend_3m"],
}
GROUPS["B1_bundle"] = GROUPS["G3_rest"] + GROUPS["G6_speed"] + GROUPS["G8_class"] + GROUPS["G11_jockey_chg"]   # ACCEPTした4グループの束
# 20261223 統合後の窓(memos/WORKLOG.md)。選定用4窓だけで採否を決める。HOLDOUT_WIN は採用分をまとめて1回だけ見る最終確認用で、2026-12-13以降は前向き専用
WINS = [("2023-11-01", "2024-05-01"), ("2024-05-01", "2024-11-01"), ("2024-11-01", "2025-05-14"), ("2025-05-14", "2025-10-19")]
HOLDOUT_WIN = ("2025-10-19", "2026-12-13")
WINS_OLD = [("2024-05-01", "2024-11-01"), ("2024-11-01", "2025-05-14"), ("2025-05-14", "2025-10-19"), ("2025-10-19", "2100-01-01")]   # 統合前の runs/ を読むスクリプト用


def check_window(pred, s0, e0, path):
    """保存済みの予測が、いまの窓のものか確かめる(古い窓の結果を黙って再利用しない)。"""
    lo, hi = pred["date"].min(), pred["date"].max(); s, e = pd.Timestamp(s0), pd.Timestamp(e0)
    assert s <= lo and hi < e and (lo - s).days <= 31 and (e - hi).days <= 31, f"{path}: 期間 {lo:%Y-%m-%d}〜{hi:%Y-%m-%d} が窓 {s0}〜{e0} と違う。保存先を新しくする"

def winner_logp(r):
    w = r[r.win].drop_duplicates("race_id").set_index("race_id")
    return np.log(w.pm)

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--groups", nargs="*", default=list(GROUPS)); ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=10)
    a = ap.parse_args()
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = P.build(df, 0, False, True)
    base = [f for f in FEATURE_COLS if f in d.columns and f not in P.DROP]
    seeds = [100 + i for i in range(a.seeds)]; rng = np.random.default_rng(7)
    out = os.path.join(root, "runs/nar_screen_v2"); os.makedirs(out, exist_ok=True)
    def run(feats, tag):
        res = []
        for i, (s0, e0) in enumerate(WINS):
            f = os.path.join(out, f"{tag}_w{i}.pkl")
            if os.path.exists(f): r = pd.read_pickle(f); check_window(r, s0, e0, f); res.append(r); continue
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            r = P.fit_predict(tr, te, feats, seeds, a.workers, "odds_pre"); r.to_pickle(f); res.append(r)
            print(f"  [{tag}] 窓{i} done", flush=True)
        return res
    b = run(base, "base")
    for g in a.groups:
        cols = [c for c in GROUPS[g] if c in d.columns]
        c = run(base + cols, g)
        diffs, per = [], []
        for rb, rc in zip(b, c):
            x = (winner_logp(rc) - winner_logp(rb)).dropna(); diffs.append(x.values); per.append(float(x.mean()))
        allx = np.concatenate(diffs); bs = E._boot_means(allx, rng)
        m, lo, hi = float(allx.mean()), float(np.quantile(bs, .005)), float(np.quantile(bs, .995))
        ok = m >= 0.0005 and lo > 0 and sum(p > 0 for p in per) >= 3
        print(f"{g}: 追加{cols}\n  プール差 {m:+.5f} 99%CI[{lo:+.5f},{hi:+.5f}] 窓別 {[round(p,5) for p in per]} 判定 {'ACCEPT' if ok else 'REJECT'}", flush=True)
        if g.startswith("B"):   # 束は、プールROI(T-0で賭け、確定で払戻)も基準と並べて出す
            for nm, rs in (("基準", b), (g, c)):
                P.summarize(f"{nm}(4窓プール)", pd.concat(rs, ignore_index=True), rng)
        json.dump({"group": g, "cols": cols, "mean": m, "lo": lo, "hi": hi, "per_window": per, "accept": bool(ok)}, open(os.path.join(out, f"result_{g}.json"), "w"), ensure_ascii=False)

if __name__ == "__main__":
    main()
