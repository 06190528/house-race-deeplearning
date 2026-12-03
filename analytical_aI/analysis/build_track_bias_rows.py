"""
トラックバイアス・展開の検定用に、functions/scrape/raceData/*.json を1馬1行の表に固める(1回だけ実行してキャッシュ)。

出力: data/cache/track_bias_rows.pkl (pandas DataFrame)
  馬ごとの列: race_id, date(YYYYMMDD、data/race_dates.json), venue(race_id[4:6]), rno(レース番号),
              track_type, distance, horse_id, horse_number, frame_number, rank(数値、中/除/取は NaN),
              rank_raw(元の文字), odds(確定単勝), popularity, cp1(corner_passing[0]), cp_last(corner_passing[-1]),
              n_corner(corner_passing の長さ), last_3f, time, sex, age, weight_carried, n_entry(同レースの登録頭数)
  レース単位の列: first_3f, last_3f_race(ペース上がり), track_condition, race_min_time

注意(手元データの事実, memos/scrape_knowledge.md 参照):
  - rank は整数のほか「中」(中止)・「除」(除外)・「取」(取消)の文字列がある。数値化できないものは rank=NaN
  - corner_passing の長さは距離で変わる(1400/1600m は2、1800m 前後は3、長距離は4)。cp1 は先頭の通過順位
  - ばんえい(venue 65)は除外しない(後段で除外する)。障害の判定(race_min_time<=160)も後段

実行: .venv/bin/python3 -m analytical_aI.analysis.build_track_bias_rows   (約数分。Pool 8並列)
"""
import glob, json, os
import multiprocessing as mp
import pandas as pd

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
RAW = os.path.join(ROOT, "functions", "scrape", "raceData")
OUT = os.path.join(ROOT, "data", "cache", "track_bias_rows.pkl")


def _num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def parse(path):
    d = json.load(open(path, encoding="utf-8"))
    rid = str(d["race_id"])
    ri = d.get("race_info") or {}
    hs = d.get("horses") or []
    rows = []
    for h in hs:
        cp = h.get("corner_passing") or []
        rk_raw = h.get("rank")
        rows.append({
            "race_id": rid, "venue": rid[4:6], "rno": int(rid[-2:]),
            "track_type": ri.get("track_type"), "distance": _num(ri.get("distance")),
            "horse_id": h.get("horse_id"), "horse_number": _num(h.get("horse_number")),
            "frame_number": _num(h.get("frame_number")),
            "rank": _num(rk_raw), "rank_raw": str(rk_raw),
            "odds": _num(h.get("odds")), "popularity": _num(h.get("popularity")),
            "cp1": _num(cp[0]) if cp else None, "cp_last": _num(cp[-1]) if cp else None,
            "n_corner": len(cp), "last_3f": _num(h.get("last_3f")), "time": _num(h.get("time")),
            "sex": h.get("sex"), "age": _num(h.get("age")), "weight_carried": _num(h.get("weight_carried")),
            "n_entry": len(hs),
            "first_3f": _num((ri.get("pace") or {}).get("first_3f")),
            "last_3f_race": _num((ri.get("pace") or {}).get("last_3f")),
            "track_condition": ri.get("track_condition"),
        })
    return rows


def main():
    files = sorted(glob.glob(os.path.join(RAW, "*.json")))
    with mp.Pool(8) as pool:
        chunks = pool.map(parse, files, chunksize=200)
    df = pd.DataFrame([r for c in chunks for r in c])
    dates = json.load(open(os.path.join(ROOT, "data", "race_dates.json"), encoding="utf-8"))
    df["date"] = df["race_id"].map({str(k): str(v) for k, v in dates.items()})
    df.to_pickle(OUT)
    print("rows", len(df), "races", df.race_id.nunique(), "no date", df.date.isna().sum())
    print(df.rank_raw[df.rank.isna()].value_counts().to_dict())


if __name__ == "__main__":
    main()
