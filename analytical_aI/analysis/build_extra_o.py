"""束O(発走前オッズの動き)の列を作り data/cache/extra_O.pkl に保存。定義は memos/prereg_o.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_o
入力: data/keibaodds_timeseries_nar.json(約450MB)。キー (race_id, horse_number)。odds_pre以前の値のみ。確定オッズは使わない。
"""
import json, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["o_last", "o_d30", "o_d30_rel", "o_d10", "o_d10_rel", "o_d5", "o_d5_rel"]


def make(p):
    """時系列dict(race_id→記録)から束Oの列を作る。(DataFrame, odds_preより後を使った件数)を返す。replay_nar_day_O.py からも使う。"""
    rows = []; bad = 0
    for rid, v in p.items():
        lab = [l for l in v["labels"]["tanpuku"] if l["kind"] == "clock"]
        if not lab: continue
        last_idx = max(range(len(v["labels"]["tanpuku"])), key=lambda i: (v["labels"]["tanpuku"][i]["kind"] == "clock") * (i + 1))
        lastmb = v["labels"]["tanpuku"][last_idx]["min_before"]
        for hn, h in v["horses"].items():
            ser = h["series"]["tanpuku"]
            if len(ser) <= last_idx: continue
            o = ser[last_idx]; o = o if o and o > 0 else np.nan
            row = [rid, int(hn), o]
            for k in ("30", "10", "5"):
                a = (h.get("at_min_before") or {}).get(k)
                if a and a.get("min_before") is not None and a["min_before"] < lastmb: bad += 1
                x = a["odds"] if a and a.get("odds") and a["odds"] > 0 else np.nan
                row.append(np.log(o) - np.log(x) if np.isfinite(o) and np.isfinite(x) else np.nan)
            rows.append(row)
    d = pd.DataFrame(rows, columns=["race_id", "horse_number", "o_last", "o_d30", "o_d10", "o_d5"])
    for k in ("o_d30", "o_d10", "o_d5"): d[k + "_rel"] = d[k] - d.groupby("race_id")[k].transform("mean")
    d = d[["race_id", "horse_number"] + COLS]; assert not d.duplicated(["race_id", "horse_number"]).any()
    return d, bad


def main():
    p = json.load(open(os.path.join(root, "data/keibaodds_timeseries_nar.json")))
    d, bad = make(p)
    print("odds_preより後の時刻を使った件数(min_before < 最後のclock):", bad)
    d.to_pickle(os.path.join(root, "data/cache/extra_O.pkl")); print(d.shape, d[COLS].notna().mean().round(3).to_dict()); print(d[COLS].describe().T.iloc[:, [1, 2, 3, 7]])


if __name__ == "__main__":
    main()
