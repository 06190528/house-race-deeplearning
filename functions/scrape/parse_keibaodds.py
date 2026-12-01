"""
keibaodds.com 時系列オッズ パーサー（Stage2）

入力: functions/scrape/keibaoddsRawJsonData/YYYY-MM-DD.json
出力: data/keibaodds_tanpuku.json

出力フォーマット:
  {
    "race_id": {
      "horses": {
        "horse_num_str": {
          "final_odds": float,    // 最終単勝オッズ
          "early_odds": float,    // 最古時点の単勝オッズ（朝オッズがあれば朝、なければ最古）
          "early_time": str,      // 最古時点のラベル（例: "07:05", "14:33"）
          "shrink_ratio": float,  // early_odds / final_odds（>1=人気上昇, <1=人気低下）
        },
        ...
      },
      "umatan_win": {             // 馬単確定（Harville評価用）
        "pair": str,              // 例: "13-9"（1着-2着）
        "prize": int,             // 100円払い戻し額
      } or null
    }
  }

キー: race_id = link_info.netkeiba（12桁、netkeiba形式と一致）
馬番: str（"1"〜"18"）

使い方:
  .venv/bin/python3 functions/scrape/parse_keibaodds.py
"""

import json
import os

RAW_DIR = os.path.join(os.path.dirname(__file__), "keibaoddsRawJsonData")
OUT_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "data", "keibaodds_tanpuku.json")


def parse_file(filepath: str) -> dict:
    """1日分のJSONを読んでrace_id→馬番→オッズ辞書を返す"""
    with open(filepath, encoding="utf-8") as f:
        data = json.load(f)

    result = {}
    races = data.get("jra_info", {}).get("race_info", [])

    for race in races:
        li = race.get("link_info", {})
        race_id = li.get("netkeiba")
        if not race_id:
            continue

        timestamps = race.get("odds_info", {}).get("time_odds_times", {}).get("tanpuku", [])
        if not timestamps:
            continue

        # index 0 = 最終オッズ、last index = 最古（朝オッズまたは最古の収集時刻）
        early_time = timestamps[-1] if timestamps else ""

        horses = {}
        for num_str, horse in race.get("horse_info", {}).items():
            tanpuku = horse.get("time_min_odds", {}).get("tanpuku", [])
            if not tanpuku:
                continue

            final_odds = tanpuku[0]
            early_odds = tanpuku[-1]

            # None/0対策
            if not final_odds or not early_odds:
                continue

            shrink = round(early_odds / final_odds, 4) if final_odds else None

            horses[num_str] = {
                "final_odds": final_odds,
                "early_odds": early_odds,
                "early_time": early_time,
                "shrink_ratio": shrink,
            }

        # 馬単確定払い戻し（Harville評価用）
        umatan_win = None
        prize_list = race.get("prize_info", {}).get("馬単", [])
        if prize_list and isinstance(prize_list, list) and prize_list[0]:
            p = prize_list[0]
            if p.get("num") and p.get("prize"):
                umatan_win = {"pair": p["num"], "prize": int(p["prize"])}

        if horses:
            result[race_id] = {"horses": horses, "umatan_win": umatan_win}

    return result


def main():
    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)

    files = sorted(os.listdir(RAW_DIR))
    print(f"処理対象: {len(files)}日分", flush=True)

    all_data = {}
    for i, fname in enumerate(files, 1):
        if not fname.endswith(".json"):
            continue
        path = os.path.join(RAW_DIR, fname)
        parsed = parse_file(path)
        all_data.update(parsed)
        if i % 50 == 0 or i == len(files):
            print(f"[{i}/{len(files)}] {fname} 累計レース数={len(all_data)}", flush=True)

    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(all_data, f, ensure_ascii=False, separators=(",", ":"))

    print(f"\n完了: {len(all_data)}レース → {OUT_PATH}")


if __name__ == "__main__":
    main()
