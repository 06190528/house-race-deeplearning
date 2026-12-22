"""
raceRawHtmlData_new/ の増分分を既存データへ「追記のみ」で統合する(既存キーは書き換えない)。

追記対象: functions/scrape/racedata/<id>.json(パース済みJSON)、data/race_dates.json、
          data/race_grades.json、data/weather_daily.json(新しい (場,年月) のみJMAから取得)

使い方:
  python3 functions/scrape/integrate_new_races.py --json-dir <パース済みJSONフォルダ> [--dry-run]
前提: ~/backup_house_race_20261126 に統合前のバックアップがあること。
"""
import argparse, glob, json, os, re, shutil, sys, time
sys.path.insert(0, os.path.dirname(__file__))
import fetch_weather as fw
import parse_race_grade as pg

HERE = os.path.dirname(os.path.abspath(__file__))
RAW_NEW = os.path.join(HERE, "raceRawHtmlData_new")
RACEDATA = os.path.join(HERE, "racedata")
DATA = os.path.join(HERE, "..", "..", "data")


def load(p):
    return json.load(open(p, encoding="utf-8"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json-dir", required=True)
    ap.add_argument("--raw-dir", default=RAW_NEW, help="生HTMLのフォルダ(既定 raceRawHtmlData_new。穴埋め分は raceRawHtmlData_new5)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    ids = sorted(f[:-5] for f in os.listdir(a.json_dir) if f.endswith(".json"))
    old_files = set(os.listdir(RACEDATA))
    dup = [i for i in ids if i + ".json" in old_files]
    assert not dup, f"既存と重複: {dup[:3]}"

    dates, grades = {}, {}
    for i in ids:
        c = open(os.path.join(a.raw_dir, i + ".html"), encoding="utf-8", errors="ignore").read()
        m = fw.DATE_RE.search(c[:3000])
        assert m, f"日付なし {i}"
        dates[i] = f"{m[1]}{int(m[2]):02d}{int(m[3]):02d}"
        h1 = re.search(r"<h1>([^<]+)", c)
        t = h1.group(1).strip() if h1 else ""
        grades[i] = pg.classify_jra(t) if pg.is_jra(i) else pg.classify_nar(t)

    rd = load(f"{DATA}/race_dates.json"); rg = load(f"{DATA}/race_grades.json")
    wd = load(f"{DATA}/weather_daily.json")
    assert not (set(rd) & set(dates)) and not (set(rg) & set(grades))
    combos = fw.collect_venue_months(dates)
    need = combos  # 既存月も取り直し、既存キーは setdefault で不変のまま新規日だけ追記
    print(f"新規 {len(ids)}件, 気象の新規(場,年月) {len(need)}件 (全{len(combos)})")
    if a.dry_run:
        return
    new_w = {}
    for v, y, m in need:
        p, b = fw.VENUE_STATION[v]
        daily = fw.parse_daily_table(fw.fetch_jma_monthly(p, b, y, m) or "")
        for d, vals in daily.items():
            new_w[f"{v}_{y}{m}{int(d):02d}"] = vals
        print(v, y, m, len(daily), flush=True)
        time.sleep(fw.SLEEP_SEC)
    for i in ids:
        shutil.copy2(os.path.join(a.json_dir, i + ".json"), os.path.join(RACEDATA, i + ".json"))
    rd.update(dates); rg.update(grades)
    for k, v in new_w.items():
        wd.setdefault(k, v)
    for name, obj in (("race_dates", rd), ("race_grades", rg), ("weather_daily", wd)):
        json.dump(obj, open(f"{DATA}/{name}.json", "w", encoding="utf-8"), ensure_ascii=False)
    print("統合完了:", len(rd), len(rg), len(wd))


if __name__ == "__main__":
    main()
