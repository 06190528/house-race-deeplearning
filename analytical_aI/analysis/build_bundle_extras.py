"""没の特徴量をまとめて測るための列を作る(Windowsの work_dnf)。登録 memos/prereg_bundle_all.md
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.build_bundle_extras
前提: build_dnf_tables 済み。distcond は通常の前処理を呼び preprocessed.pkl を上書きしうるので作らない。
data/weather_hourly.json・data/keibagojp_rider.csv.gz。
出力: data/cache/extra_OLD.pkl(前処理にあって基準に無い列)と各束の extra_*.pkl、data/cache/bundle_cols.json({"A":{束名:[列]}, "B":…, "A2":…, "B2":…})。基準の extra_M/A/T2 は作り直さず戻す。
"""
import json, os, shutil, subprocess, sys, time
import numpy as np, pandas as pd
from analytical_aI.data.preprocessor import FEATURE_COLS
from analytical_aI.analysis.eval_nar_extra import B1

C = "data/cache"; KEY = ["race_id", "horse_number"]
DROP = set("""rank time margin corner_passing last_3f prize race_first_3f race_last_3f speed_index race_pace_zscore race_last3f_zscore odds popularity avg_odds popularity_change popularity_change_ratio
omega_score omega_mark omega_score_relative omega_score_rank dnf label date race_id horse_id horse_name jockey_id trainer_id owner_id""".split())
MODS = ["dmcpa", "lkwhg", "rating", "effect", "trend", "speed", "jt", "q", "x", "y", "z", "rj", "pw"]
FILES = ["D", "C", "P", "L", "K", "W", "H", "G", "rating", "effect", "trend", "speed", "J", "Q", "X", "Y", "Z", "RJ", "PW", "HH"]
# 先読み(check_leak_old、20261224): 当日の結果を入れ替える/先のデータを足すと値が変わる列。測る列から外す
LEAK = set("""jockey_track_win_rate jockey_trainer_win_rate jockey_venue_win_rate jockey_venue_win_rate_relative trainer_track_condition_win_rate trainer_track_condition_win_rate_relative
jockey_recent_win_rate jockey_recent_win_rate_relative sire_track_type_win_rate sire_track_type_win_rate_relative frame_track_win_rate frame_track_win_rate_relative frame_course_win_rate
frame_course_win_rate_relative sex_summer_win_rate sex_summer_win_rate_relative age3_summer_win_rate age3_summer_win_rate_relative jockey_distance_win_rate jockey_distance_win_rate_relative
trainer_distance_win_rate trainer_distance_win_rate_relative horse_slow_pace_rank_ratio horse_pace_sensitivity horse_fast_close_rank_ratio horse_slow_close_rank_ratio horse_place_rate_expanding
season_sin season_cos""".split())
LATE = set("z_day_eff z_cond_dev z_bin_off z_bin_n horse_weight_trend_3m horse_weight_trend_weighted h_f1_delta h_f1_n".split())
ONLY = {"rating": ["rt_dist_off", "rt_dist_n", "tataki", "prev_gap_log"]}


def main():
    d = pd.read_pickle(f"{C}/preprocessed.pkl")["df"]; base = set(FEATURE_COLS) | set(B1)
    cols = [c for c in d.columns if c not in base and c not in DROP | LEAK]
    o = d[["race_id", "horse_number"] + [c for c in cols if c != "horse_number"]].copy(); o["race_id"] = o["race_id"].astype(str)
    if "horse_number" in cols: o["horse_no"] = o["horse_number"]; cols = [c if c != "horse_number" else "horse_no" for c in cols]
    o.to_pickle(f"{C}/extra_OLD.pkl"); print("古い列", len(cols), cols, flush=True); del d, o
    keep = [f"{C}/extra_{n}.pkl" for n in ("M", "A", "T2")]
    for p in keep: shutil.copy(p, p + ".keep")
    failed = []
    for m in MODS:
        t = time.time(); r = subprocess.run([sys.executable, "-u", "-W", "ignore", "-m", f"analytical_aI.analysis.build_extra_{m}"], capture_output=True, text=True, encoding="utf-8", errors="replace")
        print(m, "OK" if r.returncode == 0 else "失敗 " + (r.stderr.strip().splitlines() or [""])[-1][:200], f"{time.time()-t:.0f}s", flush=True)
        if r.returncode: failed.append(m)
    for p in keep: os.replace(p + ".keep", p)
    out = {"A": {"OLD": cols}, "B": {"OLD": cols}, "failed": failed}
    for n in FILES:
        p = f"{C}/extra_{n}.pkl"
        if not os.path.exists(p): print("無し", n); continue
        x = pd.read_pickle(p); cs = ONLY.get(n) or [c for c in x.columns if c not in KEY + ["date", "horse_id"] + list(base) and x[c].dtype.kind in "ifb"]
        out["B"][n] = [c for c in cs if c in x.columns]; print(n, len(out["B"][n]), flush=True)
    for k in "AB":   # A2・B2: 束Z の当日の結果が入る列、束Y(当日の実測天気)、中止馬との欠損率の差が5pt超の列を外した版
        out[k + "2"] = {n: [c for c in v if c not in LATE] for n, v in out[k].items() if n != "Y"}
    json.dump(out, open(f"{C}/bundle_cols.json", "w"), ensure_ascii=False)


if __name__ == "__main__":
    main()
