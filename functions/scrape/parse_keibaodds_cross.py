"""keibaodds.com 生JSON(全ページ版)から、他券種(馬連・ワイド・馬単・3連複・複勝)の「票率」を、
単勝と同じ発走前時点(最後のclock時点)で取り出す(Stage2・別スクリプト)。

入力: functions/scrape/keibaoddsRawJsonData_full/YYYY-MM-DD.json (horse_info[*].time_vote_rates[券種] = 馬ごとの票率の時系列)
出力: data/keibaodds_cross.pkl  (race_id=netkeiba12桁, horse_number のキー + 列)
  vr_<券種>      : 最後のclock時点の票率(その券種内でレース全馬の和≒1)
  lr_<券種>      : log(vr_<券種> / vr_tan)   ← 「馬連/ワイド…で、単勝より多く買われている馬」の歪み
  snap_min_before: 単勝の最後のclock時点の発走何分前か(0〜。None/負のレースは除外)
  n_tickets_ok   : 単勝と同じ時刻ラベルを持つ券種の数

注意(落とし穴):
  - 券種ごとに時刻ラベルの長さが違う(wide/trioは1つ少ない等)。時点は、その券種自身の time_odds_times のラベルで揃える
  - 最後のclock時点のラベルが券種間で一致しない場合、その券種はNaN(最終オッズに逃げない)
  - 「最終オッズ」ラベルは確定後の値なので使わない(買える時点の情報だけ)
  - 時系列は新しい順(index0が最新)。ラベル"最終オッズ"を除いた最初のHH:MMが最後のclock
  - 発走時刻は race_info.race_time(H:MM)。min_before = 発走 - ラベル

使い方: .venv/bin/python3 functions/scrape/parse_keibaodds_cross.py
"""
import glob, json, os, sys
import numpy as np, pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "keibaoddsRawJsonData_full")
OUT = os.path.join(HERE, "..", "..", "data", "keibaodds_cross.pkl")
TICKETS = ["huku", "umaren", "wide", "umatan", "trio"]


def hm(s):
    try:
        h, m = s.split(":")
        return int(h) * 60 + int(m)
    except Exception:
        return None


def main():
    rows = []
    nrace = nskip = 0
    for fp in sorted(glob.glob(os.path.join(RAW, "*.json"))):
        d = json.load(open(fp, encoding="utf-8"))
        for r in (d.get("jra_info") or {}).get("race_info") or []:
            rid = (r.get("link_info") or {}).get("netkeiba")
            oi, hi = r.get("odds_info") or {}, r.get("horse_info") or {}
            tot = oi.get("time_odds_times") or {}
            if not rid or not hi or "tanpuku" not in tot:
                nskip += 1
                continue
            post = hm((r.get("race_info") or {}).get("race_time") or "")
            lab_tan = tot["tanpuku"]
            ci = [i for i, l in enumerate(lab_tan) if hm(l) is not None]
            if not ci or post is None:
                nskip += 1
                continue
            i_tan = ci[0]          # 新しい順なので、最初のclockが最後の時点
            label = lab_tan[i_tan]
            mb = post - hm(label)
            if mb < 0:
                nskip += 1
                continue
            idx = {}
            for t in TICKETS:
                lt = tot.get(t) or []
                idx[t] = lt.index(label) if label in lt else None
            nrace += 1
            for k, h in hi.items():
                tvr = h.get("time_vote_rates") or {}
                tan_s = tvr.get("tanpuku") or []
                if len(tan_s) <= i_tan:
                    continue
                row = {"race_id": rid, "horse_number": int(h.get("num", k)), "vr_tan": tan_s[i_tan],
                       "snap_min_before": mb}
                ok = 0
                for t in TICKETS:
                    s = tvr.get(t) or []
                    v = s[idx[t]] if idx[t] is not None and len(s) > idx[t] else np.nan
                    row[f"vr_{t}"] = v
                    ok += int(v == v)
                row["n_tickets_ok"] = ok
                rows.append(row)
    df = pd.DataFrame(rows)
    df = df.drop_duplicates(["race_id", "horse_number"], keep="first").reset_index(drop=True)
    for t in TICKETS:
        with np.errstate(divide="ignore", invalid="ignore"):
            r_ = df[f"vr_{t}"] / df["vr_tan"]
        df[f"lr_{t}"] = np.log(r_.where((df[f"vr_{t}"] > 0) & (df["vr_tan"] > 0)))
    os.makedirs(os.path.dirname(os.path.abspath(OUT)), exist_ok=True)
    df.to_pickle(OUT)
    print(f"races={nrace} skip={nskip} rows={len(df)} -> {os.path.abspath(OUT)}")
    print(df[[c for c in df.columns if c.startswith("lr_")] + ["snap_min_before"]].describe().T.to_string())


if __name__ == "__main__":
    main()
