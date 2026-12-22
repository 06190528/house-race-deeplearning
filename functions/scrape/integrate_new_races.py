"""
新しく取得したレースを既存データへ「追記のみ」で統合する(既存キーは書き換えない)。前段は prep_new_races.py。

追記対象: functions/scrape/racedata/<id>.json、data/race_dates.json、data/race_grades.json、data/weather_daily.json
使い方:
  python3 functions/scrape/integrate_new_races.py --json-dir <パース済みJSON> --prep <prepの出力フォルダ> --tag new5 [--dry-run]
安全策: 空き容量を確認し、書き換える3ファイルの写しと、追加した race_id の一覧を data/integrations/<tag>/ に残す
  (added_ids.json を除けば統合前のレース集合を再現できる)。3ファイルは一時ファイルに書いてから置き換える。
"""
import argparse, json, os, shutil, sys

HERE = os.path.dirname(os.path.abspath(__file__))
RACEDATA = os.path.join(HERE, "racedata")
DATA = os.path.join(HERE, "..", "..", "data")
FILES = ("race_dates", "race_grades", "weather_daily")


def load(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def dump(p, o):
    with open(p + ".tmp", "w", encoding="utf-8") as f:
        json.dump(o, f, ensure_ascii=False); f.flush(); os.fsync(f.fileno())
    os.replace(p + ".tmp", p)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json-dir", required=True); ap.add_argument("--prep", required=True); ap.add_argument("--tag", required=True)
    ap.add_argument("--min-free-gb", type=float, default=5.0, help="統合後に残しておく空き容量")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    meta = load(os.path.join(a.prep, "meta.json")); bad = load(os.path.join(a.prep, "problems.json"))
    wp = os.path.join(a.prep, "weather.json"); new_w = load(wp) if os.path.exists(wp) else {}
    ids = sorted(meta)
    miss = [i for i in ids if not os.path.exists(os.path.join(a.json_dir, i + ".json"))]
    assert not miss, f"JSONが無い: {len(miss)} {miss[:3]}"
    old_files = set(os.listdir(RACEDATA)); dup = [i for i in ids if i + ".json" in old_files]
    assert not dup, f"既存と重複: {len(dup)} {dup[:3]}"
    cur = {n: load(f"{DATA}/{n}.json") for n in FILES}
    assert not set(cur["race_dates"]) & set(ids) and not set(cur["race_grades"]) & set(ids)
    size = sum(os.path.getsize(os.path.join(a.json_dir, i + ".json")) for i in ids)
    free = shutil.disk_usage(RACEDATA).free
    add_w = {k: v for k, v in new_w.items() if k not in cur["weather_daily"]}
    print(f"追加レース {len(ids)} / 除外(問題あり) {len(bad)} / 気象の追加 {len(add_w)}日 / JSON {size/1e9:.2f}GB / 空き {free/1e9:.1f}GB")
    if free - size < a.min_free_gb * 1e9:
        sys.exit(f"空き容量が足りない(統合後に {a.min_free_gb}GB 残す設定)。何も変更していない")
    if a.dry_run:
        return
    log = os.path.join(DATA, "integrations", a.tag); os.makedirs(log)  # 同じtagの二重実行はここで止まる
    for n in FILES:
        shutil.copy2(f"{DATA}/{n}.json", os.path.join(log, f"{n}_before.json"))
    dump(os.path.join(log, "added_ids.json"), ids)
    for i in ids:
        shutil.copy2(os.path.join(a.json_dir, i + ".json"), os.path.join(RACEDATA, i + ".json"))
    cur["race_dates"].update({i: meta[i]["date"] for i in ids}); cur["race_grades"].update({i: meta[i]["grade"] for i in ids})
    cur["weather_daily"].update(add_w)
    for n in FILES:
        dump(f"{DATA}/{n}.json", cur[n])
    print("統合完了:", {n: len(cur[n]) for n in FILES})


if __name__ == "__main__":
    main()
