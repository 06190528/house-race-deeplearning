"""liveOddsRawData(fetch_live_odds.py の保存)から束Oの列を作る。NARの単勝オッズのみ(JRAは未対応)。
使い方:
  .venv/bin/python3 functions/scrape/live_odds_to_O.py --date 20261216            # 集計だけ表示
  .venv/bin/python3 functions/scrape/live_odds_to_O.py --date 20261216 --save     # data/cache/live_O_<date>.pkl に保存
  --root <dir>  liveOddsRawData の置き場を変える(Windowsから pull したものを読む時)
コードから: from functions.scrape.live_odds_to_O import load_day, make_live_O
入力: <root>/<YYYYMMDD>/<race_id>_m<30|10|05|02>.json (meta + body=クリーンHTML)
出力: DataFrame[race_id, horse_number, o_last, o_d30, o_d30_rel, o_d10, o_d10_rel, o_d5, o_d5_rel]
  列の定義は analytical_aI/analysis/build_extra_o.py の make() と同じ(prereg_o.md):
  o_last = 最後のスナップショットの単勝(学習の odds_pre=最後のclock時点に相当)
  o_dK = log(o_last) - log(K分前のスナップショットの単勝)、_rel = 同レース全馬の平均を引いたもの。
  K分前のスナップショットが「最後より前」でない時(例: m02が無くm05が最後)は、その列をNaNにする(自分との差=0を入れない)。
注意(過去との差。memos/WORKLOG.md 20261216): 学習の「30分前」は中央値36分前、liveは26〜30分前。o_d30のSDは約7%小さく出る。
"""
import argparse, glob, json, os, re, sys
import numpy as np, pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
DEFAULT_RAW = os.path.join(HERE, "liveOddsRawData")
COLS = ["o_last", "o_d30", "o_d30_rel", "o_d10", "o_d10_rel", "o_d5", "o_d5_rel"]
OFFSETS = (30, 10, 5, 2)   # 大きい順(古い順)

_TABLE = re.compile(r'<table class="RaceOdds_HorseList_Table Ninki">(.*?)</table>', re.S)
_ROW = re.compile(r'<tr>\s*<td class="Ninki">.*?</tr>', re.S)
_HN = re.compile(r'<td class="Waku">\s*(\d+)\s*</td>')
_ODDS = re.compile(r'<td class="Odds"><span class="Odds ?">\s*([^<]*?)\s*</span></td>')


def parse_nar_html(body):
    """NARオッズページのHTML → {馬番: 単勝オッズ(float, 取れない/取消はNaN)}。最初の表(単勝・複勝)を使う。"""
    m = _TABLE.search(body)
    if not m: return {}
    out = {}
    for row in _ROW.findall(m.group(1)):
        hn = _HN.search(row); od = _ODDS.findall(row)
        if not hn or not od: continue
        try: x = float(od[0])
        except ValueError: x = np.nan
        out[int(hn.group(1))] = x if x > 0 else np.nan
    return out


def load_day(date, raw_root=DEFAULT_RAW):
    """1日分を読む。戻り値 {race_id: {offset(int): {"mb": 実際の発走何分前, "odds": {馬番: オッズ}}}}。NARのみ。"""
    races = {}
    for f in sorted(glob.glob(os.path.join(raw_root, date, "*_m??.json"))):
        try: d = json.load(open(f))
        except (ValueError, OSError): continue   # 書き込み途中・壊れたファイルは飛ばす
        meta = d.get("meta", {})
        if meta.get("kind") != "nar" or meta.get("post_time_mismatch"): continue
        odds = parse_nar_html(d.get("body", ""))
        if not odds or not np.isfinite(list(odds.values())).any(): continue
        races.setdefault(meta["race_id"], {})[int(meta["slot_min_before"])] = {"mb": meta.get("minutes_before_actual"), "odds": odds}
    return races


def make_live_O(races):
    """load_day の結果 → 束Oの列(build_extra_o.make と同じ定義)。(DataFrame, 情報dict)を返す。"""
    rows = []; info = {"races": 0, "no_snapshot": 0, "last_is_m02": 0, "last_other": 0}
    for rid, snaps in races.items():
        avail = [k for k in OFFSETS if k in snaps]
        if not avail: info["no_snapshot"] += 1; continue
        last_k = min(avail)   # 発走に最も近い
        info["races"] += 1; info["last_is_m02" if last_k == 2 else "last_other"] += 1
        last = snaps[last_k]["odds"]
        for hn, o in last.items():
            row = [rid, hn, o if np.isfinite(o) else np.nan]
            for k in (30, 10, 5):
                s = snaps.get(k)
                x = s["odds"].get(hn, np.nan) if s and k > last_k else np.nan   # 最後より前のスナップショットだけ使う
                row.append(np.log(o) - np.log(x) if np.isfinite(o) and np.isfinite(x) else np.nan)
            rows.append(row)
    d = pd.DataFrame(rows, columns=["race_id", "horse_number", "o_last", "o_d30", "o_d10", "o_d5"])
    for k in ("o_d30", "o_d10", "o_d5"): d[k + "_rel"] = d[k] - d.groupby("race_id")[k].transform("mean")
    d = d[["race_id", "horse_number"] + COLS]
    assert not d.duplicated(["race_id", "horse_number"]).any()
    return d, info


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True); ap.add_argument("--root", default=DEFAULT_RAW); ap.add_argument("--save", action="store_true")
    a = ap.parse_args()
    races = load_day(a.date, a.root)
    d, info = make_live_O(races)
    print(a.date, info, "行", len(d))
    if len(d): print(d[COLS].notna().mean().round(3).to_dict()); print(d[COLS].describe().T.iloc[:, [1, 2, 3, 7]])
    if a.save:
        p = os.path.join(ROOT, "data/cache", f"live_O_{a.date}.pkl"); d.to_pickle(p); print("保存:", p)


if __name__ == "__main__":
    main()
