"""統合(integrate_new_races.py)の前段。生HTMLから日付・グレードを抜き、足りない日の気象(JMA)を取得して、小さなJSONにする。Windowsで回す用。

使い方(functions/scrape で):
  python prep_new_races.py --raw raceRawHtmlData_new5 --json raceJson_new5 --out prep_new5 [--weather-have <weather_daily.jsonの写し>]
出力(<out>/):
  meta.json    {race_id: {"date": "YYYYMMDD", "grade": n, "horses": 頭数}}   problems.json {race_id: 理由}(日付なし・JSONなし・出走馬0頭)
  weather.json {"場_YYYYMMDD": 値}  1件取得するごとに保存し、weather_done.json にある(場,年,月)は飛ばす(再開可)
小倉(10)は対応する観測所の番号が不明で、既存データにも気象が無いので対象外。
--weather-have を渡さなければ気象は取得しない。渡すと、新しいレースの日のキーが無い(場,年,月)だけを取る。
"""
import argparse, json, os, re, time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import fetch_weather as fw
import parse_race_grade as pg

H = Path(__file__).resolve().parent


def dump(p, o):
    t = Path(str(p) + ".tmp"); t.write_text(json.dumps(o, ensure_ascii=False), encoding="utf-8"); os.replace(t, p)


def one(arg):
    raw, js, i = arg
    c = open(os.path.join(raw, i + ".html"), encoding="utf-8", errors="ignore").read()
    m = fw.DATE_RE.search(c[:3000])
    if not m:
        return i, None, "日付なし"
    h1 = re.search(r"<h1>([^<]+)", c); t = h1.group(1).strip() if h1 else ""
    try:
        n = len(json.load(open(os.path.join(js, i + ".json"), encoding="utf-8"))["horses"])
    except FileNotFoundError:
        return i, None, "JSONなし"
    except Exception as e:  # noqa: BLE001
        return i, None, f"JSON不正 {type(e).__name__}"
    r = {"date": f"{m[1]}{int(m[2]):02d}{int(m[3]):02d}", "grade": pg.classify_jra(t) if pg.is_jra(i) else pg.classify_nar(t), "horses": n}
    return i, r, None if n else "出走馬0頭"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True); ap.add_argument("--json", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--weather-have"); ap.add_argument("--weather-extra", help="追加で取る [場,年,月] のJSON"); ap.add_argument("--procs", type=int, default=4)
    a = ap.parse_args()
    out = H / a.out; out.mkdir(exist_ok=True)
    ids = sorted(f[:-5] for f in os.listdir(H / a.raw) if f.endswith(".html"))
    meta, bad = {}, {}
    with ProcessPoolExecutor(a.procs) as ex:
        for i, r, e in ex.map(one, [(str(H / a.raw), str(H / a.json), i) for i in ids], chunksize=200):
            if e: bad[i] = e
            else: meta[i] = r
    dump(out / "meta.json", meta); dump(out / "problems.json", bad)
    print(f"meta {len(meta)} / 問題 {len(bad)} {list(bad.items())[:3]}", flush=True)
    if not a.weather_have:
        return
    have = set(json.load(open(a.weather_have, encoding="utf-8")))
    need = sorted({(i[4:6], r["date"][:4], r["date"][4:6]) for i, r in meta.items()
                   if i[4:6] in fw.VENUE_STATION and i[4:6] != "10" and f"{i[4:6]}_{r['date']}" not in have}
                  | {tuple(x) for x in (json.load(open(a.weather_extra, encoding="utf-8")) if a.weather_extra else [])})
    fw_, fd = out / "weather.json", out / "weather_done.json"
    w = json.load(open(fw_, encoding="utf-8")) if fw_.exists() else {}
    done = {tuple(x) for x in json.load(open(fd, encoding="utf-8"))} if fd.exists() else set()
    todo = [x for x in need if x not in done]
    print(f"気象: 必要 {len(need)} 残り {len(todo)}", flush=True)
    fail = set()
    for k, (v, y, m) in enumerate(todo, 1):
        p, b = fw.VENUE_STATION[v]
        d = fw.parse_daily_table(fw.fetch_jma_monthly(p, b, y, m) or "")
        if d:
            for day, vals in d.items(): w[f"{v}_{y}{m}{int(day):02d}"] = vals
            done.add((v, y, m)); fail = set()
        else:
            fail.add(v); print("取得できず", v, y, m, flush=True)
            if len(fail) >= 4: print("4つの場で続けて失敗したので停止(サイト側の拒否の疑い)", flush=True); break
        if k % 20 == 0 or k == len(todo):
            dump(fw_, w); dump(fd, sorted(done)); print(f"  {k}/{len(todo)}", flush=True)
        time.sleep(fw.SLEEP_SEC)
    dump(fw_, w); dump(fd, sorted(done)); print("終了", len(w), flush=True)


if __name__ == "__main__":
    main()
