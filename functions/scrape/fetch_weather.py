"""
気象庁（JMA）の過去気象データをダウンロードして data/weather_daily.json に保存する。

出力:
  data/race_dates.json   : {race_id: "YYYYMMDD"}
  data/weather_daily.json: {"VV_YYYYMMDD": {temp_mean, temp_max, temp_min, precip, wind_speed, humidity}}

使い方:
  .venv/bin/python3 functions/scrape/fetch_weather.py

競馬場コード → JMA観測所マッピング（daily_s1.php 気象官署）:
  JRA 01=札幌 02=函館 03=福島 04=新潟 05=東京 06=中山 07=中京 08=京都 09=阪神 10=小倉
  NAR 30=門別 35=盛岡 36=水沢 42=浦和 43=船橋 44=大井 45=川崎
       46=金沢 47=笠松 48=名古屋 50=園田 51=姫路 54=高知 55=佐賀
"""

import re
import os
import json
import glob
import time
import urllib.request
from collections import defaultdict

# ---------------------------------------------------------------------------
# 設定
# ---------------------------------------------------------------------------
HTML_DIR = os.path.join(os.path.dirname(__file__), "raceRawHtmlData")
DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "data")
OUT_DATES   = os.path.join(DATA_DIR, "race_dates.json")
OUT_WEATHER = os.path.join(DATA_DIR, "weather_daily.json")
CACHE_FILE  = os.path.join(DATA_DIR, "weather_cache.json")  # 途中保存用
SLEEP_SEC   = 1.5   # JMAへのリクエスト間隔

# 競馬場コード (venue_code 2桁文字列) → (prec_no, block_no)
VENUE_STATION = {
    # JRA
    "01": (14, 47412),  # 札幌競馬場 → 札幌
    "02": (14, 47430),  # 函館競馬場 → 函館
    "03": (36, 47595),  # 福島競馬場 → 福島
    "04": (54, 47604),  # 新潟競馬場 → 新潟
    "05": (44, 47662),  # 東京競馬場 → 東京
    "06": (45, 47682),  # 中山競馬場 → 千葉
    "07": (51, 47636),  # 中京競馬場 → 名古屋
    "08": (61, 47759),  # 京都競馬場 → 京都
    "09": (63, 47770),  # 阪神競馬場 → 神戸
    "10": (82, 47812),  # 小倉競馬場 → 北九州
    # NAR
    "30": (14, 47426),  # 門別競馬場 → 浦河
    "35": (33, 47584),  # 盛岡競馬場 → 盛岡
    "36": (33, 47584),  # 水沢競馬場 → 盛岡（水沢は廃止済み）
    "42": (43, 47626),  # 浦和競馬場 → 熊谷
    "43": (45, 47682),  # 船橋競馬場 → 千葉
    "44": (44, 47662),  # 大井競馬場 → 東京
    "45": (46, 47670),  # 川崎競馬場 → 横浜
    "46": (56, 47605),  # 金沢競馬場 → 金沢
    "47": (52, 47632),  # 笠松競馬場 → 岐阜
    "48": (51, 47636),  # 名古屋競馬場 → 名古屋
    "50": (63, 47770),  # 園田競馬場 → 神戸
    "51": (63, 47769),  # 姫路競馬場 → 姫路
    "54": (74, 47893),  # 高知競馬場 → 高知
    "55": (85, 47813),  # 佐賀競馬場 → 佐賀
    # 65: ばんえい除外
}

DATE_RE = re.compile(r"(\d{4})年(\d{1,2})月(\d{1,2})日")


# ---------------------------------------------------------------------------
# Step 1: HTMLからrace_id → 日付マッピングを作成
# ---------------------------------------------------------------------------
def extract_race_dates():
    html_files = sorted(glob.glob(os.path.join(HTML_DIR, "*.html")))
    print(f"Step1: Parsing {len(html_files):,} HTML files for race dates...")

    dates = {}
    errors = 0
    for i, path in enumerate(html_files):
        if i % 10000 == 0:
            print(f"  {i:,}/{len(html_files):,}...")
        race_id = os.path.basename(path).replace(".html", "")
        try:
            with open(path, encoding="utf-8", errors="ignore") as fh:
                content = fh.read(3000)
            m = DATE_RE.search(content)
            if m:
                y, mo, d = m.groups()
                dates[race_id] = f"{y}{int(mo):02d}{int(d):02d}"
            else:
                errors += 1
        except Exception:
            errors += 1

    print(f"  Done: {len(dates):,} dates, {errors} parse errors")
    return dates


# ---------------------------------------------------------------------------
# Step 2: 必要な (venue, year, month) の組み合わせを収集
# ---------------------------------------------------------------------------
def collect_venue_months(race_dates):
    combos = set()
    for race_id, date_str in race_dates.items():
        venue = race_id[4:6]
        if venue not in VENUE_STATION:
            continue
        year  = date_str[:4]
        month = date_str[4:6]
        combos.add((venue, year, month))
    print(f"Step2: {len(combos):,} unique (venue, year, month) to fetch")
    return sorted(combos)


# ---------------------------------------------------------------------------
# Step 3: JMA 月別データを取得・解析
# ---------------------------------------------------------------------------
def fetch_jma_monthly(prec_no, block_no, year, month):
    url = (
        f"https://www.data.jma.go.jp/stats/etrn/view/daily_s1.php"
        f"?prec_no={prec_no}&block_no={block_no}&year={year}&month={int(month)}&day=&view="
    )
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.read().decode("utf-8", errors="ignore")
    except Exception as e:
        print(f"    FETCH ERROR ({prec_no},{block_no},{year}/{month}): {e}")
        return None


def parse_daily_table(html):
    """JMA daily_s1 HTMLテーブルから日別気象値を抽出。
    確認済み列順（2022年東京観測所）:
      [0]=日, [1]=現地気圧, [2]=海面気圧,
      [3]=降水量合計, [4]=降水量最大(1h), [5]=降水量最大(10min),
      [6]=気温平均, [7]=気温最高, [8]=気温最低,
      [9]=湿度平均, [10]=湿度最小,
      [11]=風速平均, ...
    """
    result = {}
    rows = re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.DOTALL)

    def clean(s):
        s = re.sub(r"<[^>]+>", "", s)
        return s.replace("&nbsp;", "").replace("\n", "").replace("\r", "").strip()

    def to_float(s):
        try:
            return float(s)
        except (ValueError, TypeError):
            return None

    for row in rows:
        cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.DOTALL)
        if not cells:
            continue
        cleaned = [clean(c) for c in cells]
        if not cleaned:
            continue

        try:
            day = int(cleaned[0])
        except (ValueError, IndexError):
            continue
        if not (1 <= day <= 31):
            continue
        if len(cleaned) < 12:
            continue

        result[day] = {
            "temp_mean":  to_float(cleaned[6]) if len(cleaned) > 6 else None,
            "temp_max":   to_float(cleaned[7]) if len(cleaned) > 7 else None,
            "temp_min":   to_float(cleaned[8]) if len(cleaned) > 8 else None,
            "precip":     to_float(cleaned[3]) if len(cleaned) > 3 else None,
            "wind_speed": to_float(cleaned[11]) if len(cleaned) > 11 else None,
            "humidity":   to_float(cleaned[9])  if len(cleaned) > 9 else None,
        }

    return result


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------
def main():
    os.makedirs(DATA_DIR, exist_ok=True)

    # --- Step 1: 日付マッピング ---
    race_dates = extract_race_dates()
    with open(OUT_DATES, "w", encoding="utf-8") as fh:
        json.dump(race_dates, fh, ensure_ascii=False)
    print(f"  Saved: {OUT_DATES}")

    # --- Step 2: 必要コンボ一覧 ---
    combos = collect_venue_months(race_dates)

    # --- Step 3: キャッシュ読み込み（途中再開用）---
    if os.path.exists(CACHE_FILE):
        with open(CACHE_FILE, encoding="utf-8") as fh:
            weather_cache = json.load(fh)
        print(f"Step3: Resuming from cache ({len(weather_cache):,} keys already fetched)")
    else:
        weather_cache = {}

    # 済みの (venue,year,month) を skip
    done_keys = set(weather_cache.keys())

    errors = 0
    for i, (venue, year, month) in enumerate(combos):
        combo_key = f"{venue}_{year}_{month}"
        if combo_key in done_keys:
            continue

        prec_no, block_no = VENUE_STATION[venue]
        print(f"[{i+1}/{len(combos)}] venue={venue} {year}/{month} ({prec_no},{block_no})", end=" ", flush=True)

        html = fetch_jma_monthly(prec_no, block_no, year, month)
        if html is None:
            errors += 1
            weather_cache[combo_key] = {}
            print("→ ERROR")
        else:
            daily = parse_daily_table(html)
            weather_cache[combo_key] = daily
            print(f"→ {len(daily)} days")

        # 10件ごとにキャッシュ保存（途中再開のため）
        if (i + 1) % 10 == 0:
            with open(CACHE_FILE, "w", encoding="utf-8") as fh:
                json.dump(weather_cache, fh, ensure_ascii=False)

        time.sleep(SLEEP_SEC)

    # --- Step 4: weather_cache を "VV_YYYYMMDD" → dict 形式に変換 ---
    print("\nStep4: Converting to weather_daily.json ...")
    weather_daily = {}
    for combo_key, daily in weather_cache.items():
        venue, year, month = combo_key.split("_")
        for day, vals in daily.items():
            date_str = f"{year}{month}{int(day):02d}"
            key = f"{venue}_{date_str}"
            weather_daily[key] = vals

    with open(OUT_WEATHER, "w", encoding="utf-8") as fh:
        json.dump(weather_daily, fh, ensure_ascii=False)
    print(f"  Saved: {OUT_WEATHER} ({len(weather_daily):,} entries)")

    # --- 統計 ---
    non_null = sum(1 for v in weather_daily.values() if v.get("temp_mean") is not None)
    print(f"  temp_mean 非null: {non_null:,} / {len(weather_daily):,}")
    print(f"  エラー: {errors}")

    # キャッシュ削除
    if os.path.exists(CACHE_FILE):
        os.remove(CACHE_FILE)
    print("Done.")


if __name__ == "__main__":
    main()
