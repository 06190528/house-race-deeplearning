"""
keibaodds.com 時系列オッズ パーサー（Stage2・時系列版）

入力: functions/scrape/keibaoddsRawJsonData/YYYY-MM-DD.json （1日分・1ページ目のみ＝約2レース/日。下の「注意」参照）
      存在すれば functions/scrape/keibaoddsRawJsonData_full/YYYY-MM-DD.json も読む（全ページ取得版。同じレース構造）
出力: data/keibaodds_timeseries.json   （既存の data/keibaodds_tanpuku.json は上書きしない）

出力フォーマット（race_id = netkeiba 12桁。キーはレースごと）:
  {
    "race_id": {
      "date": "2021-05-01", "track": "東京", "race_no": 12, "post_time": "16:25",
      "labels": {"tanpuku": [ {"label": "06:03", "min_before": 622, "kind": "clock"}, ..., {"label": "最終オッズ", "min_before": null, "kind": "final"} ]},
         // 時系列は古い順（早い時点 → 締切近く）。kind: "clock"=HH:MM の収集時刻, "final"=最終オッズ
         // min_before = 発走時刻 - 収集時刻（分）。0以上の整数。clockのみ値あり
      "horses": {
        "1": {
          "pop": 11,                            // 確定後の人気（horse_info.pop）
          "series": {"tanpuku": [29.5, ...], "fukusho_min": [5.6, ...]},  // labels と同じ順・同じ長さ
          "final":  {"label": "最終オッズ", "kind": "final", "odds": 29.5},  // 最後の時点（最終オッズがあればそれ）
          "early":  {"label": "06:03", "kind": "clock", "min_before": 622, "odds": 18.9},  // 最古の時点
          "at_min_before": {                    // 発走N分前以前で最も新しい時点（締切N分前相当）
             "60": {"label","kind","min_before","odds"} or null,
             "30": ..., "15": ..., "10": ..., "5": ...
          },
          "shrink_ratio": 0.6,                  // early / final （>1=人気上昇, <1=人気低下）
          "last_move_ratio": 1.02               // 最後の2時点の比（直前の変動。最後のclock時点 / その1つ前）、取れない時はnull
        }
      },
      "umatan_win": {"pair": "13-7", "prize": 3020} or null,
      "meta": {"n_labels": 23, "has_final_label": true}
    }
  }

注意（落とし穴）:
  - 生JSONは「1ページ=2レース」。fetch_keibaodds.py は page=1 しか保存していないため、1日あたり2レース（約1002レース）しか入っていない。
    全レースを得るには page=2..ceil(total_count/2) も取得する必要がある（total_count = その日のJRAレース数）。
    取得は fetch_keibaodds.py（ページング対応版）で、保存先を keibaoddsRawJsonData_full/ にする。
  - 「最終オッズ」ラベルが無いレースがある（約18%）。その場合 final は最後の時刻ラベル（締切直前の時点）で、meta.has_final_label=false。
    確定オッズ（netkeiba の odds）とは一致しない場合がある。突合は下の検証で確認。
  - time_odds_times の順は「新しい順」（index 0 が最終/最新）。ここでは古い順に並べ直す。
  - 時点ラベルは分単位。at_min_before は「N分以上前」の最新時点なので、実際の時刻は min_before で確認する。

使い方:
  .venv/bin/python3 functions/scrape/parse_keibaodds_timeseries.py            # 全件パース → data/keibaodds_timeseries.json
  .venv/bin/python3 functions/scrape/parse_keibaodds_timeseries.py --validate  # 出力を読み、netkeiba(raceData)との突合・件数を表示
"""

import json
import os
import sys
import glob
import collections

HERE = os.path.dirname(os.path.abspath(__file__))
RAW_DIRS = [
    os.path.join(HERE, "keibaoddsRawJsonData_full"),   # 全ページ版（あれば優先）
    os.path.join(HERE, "keibaoddsRawJsonData"),        # 既存（1ページ版）
]
OUT_PATH = os.path.join(HERE, "..", "..", "data", "keibaodds_timeseries.json")
RACEDATA_DIR = os.path.join(HERE, "raceData")
FINAL_LABEL = "最終オッズ"
MIN_BEFORE_THRESHOLDS = [60, 30, 15, 10, 5]
# 時系列を持つ券種（time_min_odds のキー → 出力名）
SERIES_TYPES = {"tanpuku": "tanpuku", "huku": "fukusho_min"}


def hm_to_min(hm: str):
    """'HH:MM' → 0時からの分。失敗時 None"""
    try:
        h, m = hm.split(":")
        return int(h) * 60 + int(m)
    except (ValueError, AttributeError):
        return None


def build_labels(labels_newest_first, post_time):
    """時点ラベル（新しい順）→ 古い順の辞書リスト。min_before を付ける"""
    post = hm_to_min(post_time)
    out = []
    for lab in reversed(labels_newest_first):
        if lab == FINAL_LABEL:
            out.append({"label": lab, "kind": "final", "min_before": None})
        else:
            t = hm_to_min(lab)
            mb = (post - t) if (post is not None and t is not None) else None
            out.append({"label": lab, "kind": "clock", "min_before": mb})
    return out


def point(lbl_entry, odds):
    return {"label": lbl_entry["label"], "kind": lbl_entry["kind"],
            "min_before": lbl_entry["min_before"], "odds": odds}


def parse_race(race: dict, date: str):
    ri = race.get("race_info") or {}
    li = race.get("link_info") or {}
    race_id = li.get("netkeiba")
    if not race_id:
        return None, "no_netkeiba_id"
    odds_info = race.get("odds_info") or {}
    time_labels = odds_info.get("time_odds_times") or {}
    post_time = ri.get("race_time") or ""
    horse_info = race.get("horse_info") or {}
    if not horse_info:
        return None, "no_horses"

    # 券種ごとの時点ラベル（古い順）
    labels = {}
    for src in SERIES_TYPES:
        raw = time_labels.get(src) or []
        if raw:
            labels[SERIES_TYPES[src]] = build_labels(raw, post_time)
    if "tanpuku" not in labels:
        return None, "no_tanpuku_series"
    tan_labels = labels["tanpuku"]
    n = len(tan_labels)

    horses = {}
    for num_str, h in horse_info.items():
        tmo = h.get("time_min_odds") or {}
        ser = {}
        for src, name in SERIES_TYPES.items():
            vals = tmo.get(src) or []
            lab = labels.get(name)
            if vals and lab and len(vals) == len(lab):
                ser[name] = list(reversed(vals))  # 古い順に揃える
        tvals = ser.get("tanpuku")
        if not tvals:
            continue
        lab_list = tan_labels
        # 0/None は欠損扱い（値として使わない）
        pairs = [(lab_list[i], tvals[i]) for i in range(n) if tvals[i]]
        if not pairs:
            continue
        early_lab, early_odds = pairs[0]
        final_lab, final_odds = pairs[-1]
        at = {}
        for th in MIN_BEFORE_THRESHOLDS:
            cand = [(l, o) for l, o in pairs if l["min_before"] is not None and l["min_before"] >= th]
            at[str(th)] = point(*cand[-1]) if cand else None
        last_move = None
        if len(pairs) >= 2:
            (pl, po), (ql, qo) = pairs[-2], pairs[-1]
            last_move = round(qo / po, 4) if po else None
        horses[num_str] = {
            "pop": None,
            "series": ser,
            "final": point(final_lab, final_odds),
            "early": point(early_lab, early_odds),
            "at_min_before": at,
            "shrink_ratio": round(early_odds / final_odds, 4) if final_odds else None,
            "last_move_ratio": last_move,
        }
    if not horses:
        return None, "no_valid_odds"

    for num_str, h in horse_info.items():
        if num_str in horses:
            horses[num_str]["pop"] = h.get("pop")

    umatan_win = None
    prize_list = (race.get("prize_info") or {}).get("馬単") or []
    if prize_list and isinstance(prize_list, list) and prize_list[0]:
        p = prize_list[0]
        if p.get("num") and p.get("prize"):
            umatan_win = {"pair": p["num"], "prize": int(p["prize"])}

    has_final = FINAL_LABEL in [x["label"] for x in tan_labels]
    rec = {
        "date": date,
        "track": ri.get("track"),
        "race_no": ri.get("race"),
        "post_time": post_time,
        "labels": labels,
        "horses": horses,
        "umatan_win": umatan_win,
        "meta": {"n_labels": n, "has_final_label": has_final},
    }
    return (race_id, rec), "ok"


def iter_raw_files():
    """同じ日付は全ページ版を優先する"""
    seen = {}
    for d in RAW_DIRS:
        for path in sorted(glob.glob(os.path.join(d, "*.json"))):
            date = os.path.basename(path)[:-5]
            if date not in seen:
                seen[date] = path
    return [(date, seen[date]) for date in sorted(seen)]


def run_parse():
    out = {}
    stats = collections.Counter()
    files = iter_raw_files()
    print(f"処理対象: {len(files)}日分", flush=True)
    for date, path in files:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        races = (data.get("jra_info") or {}).get("race_info") or []
        if not races:
            stats["day_no_races"] += 1
        for race in races:
            res, why = parse_race(race, date)
            stats[why] += 1
            if res is None:
                continue
            rid, rec = res
            if rid in out:
                stats["dup_race_id"] += 1
                continue
            out[rid] = rec
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"完了: {len(out)}レース, 馬{sum(len(r['horses']) for r in out.values())}頭 → {OUT_PATH}")
    print("内訳:", dict(stats))


def run_validate():
    if not os.path.exists(OUT_PATH):
        sys.exit("出力がありません。先にパースしてください")
    with open(OUT_PATH, encoding="utf-8") as f:
        out = json.load(f)
    n_races = len(out)
    n_horses = sum(len(r["horses"]) for r in out.values())
    print(f"レース数={n_races} 馬数={n_horses}")
    nl = collections.Counter(r["meta"]["n_labels"] for r in out.values())
    print("時点数の分布(n_labels: レース数):", sorted(nl.items()))
    print("最終オッズラベルあり:", sum(r["meta"]["has_final_label"] for r in out.values()), "/", n_races)
    print("単勝の時系列が1時点のみ:", sum(1 for r in out.values() if r["meta"]["n_labels"] == 1))

    # netkeiba raceData との突合（race_id と 馬番 → 確定単勝 odds）
    rd_ids = set(x[:-5] for x in os.listdir(RACEDATA_DIR) if x.endswith(".json")) if os.path.isdir(RACEDATA_DIR) else set()
    in_rd = [rid for rid in out if rid in rd_ids]
    print(f"netkeiba raceData に存在するrace_id: {len(in_rd)}/{n_races} ({len(in_rd)/max(n_races,1):.1%})")

    match_final = mismatch_final = 0
    match_last = mismatch_last = 0
    per_race_all_ok = 0
    checked_races = 0
    for rid in in_rd:
        with open(os.path.join(RACEDATA_DIR, rid + ".json"), encoding="utf-8") as f:
            rd = json.load(f)
        nk = {}
        for h in rd.get("horses") or []:
            if h.get("horse_number") is not None and h.get("odds") is not None:
                nk[str(h["horse_number"])] = float(h["odds"])
        rec = out[rid]
        has_final = rec["meta"]["has_final_label"]
        ok_race = True
        checked_races += 1
        for num, h in rec["horses"].items():
            if num not in nk:
                continue
            ok = abs(h["final"]["odds"] - nk[num]) <= 0.05 + 1e-9
            if has_final and h["final"]["kind"] == "final":
                match_final += ok
                mismatch_final += (not ok)
            else:
                match_last += ok
                mismatch_last += (not ok)
            ok_race = ok_race and ok
        per_race_all_ok += ok_race
    print(f"突合レース数: {checked_races}")
    print(f"final（最終オッズあり）: 一致={match_final} 不一致={mismatch_final}")
    print(f"final（最終オッズなし＝最後の時刻）: 一致={match_last} 不一致={mismatch_last}")
    print(f"全頭一致のレース: {per_race_all_ok}/{checked_races}")


if __name__ == "__main__":
    if "--validate" in sys.argv:
        run_validate()
    else:
        run_parse()
