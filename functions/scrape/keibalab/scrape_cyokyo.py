"""
keibalab 調教評価ページ スクレイパー

取得データ:
  - 馬番・馬名・horse_id
  - 調教評価グレード（A/B/C/S等）
  - 調教コース（坂路 / CW / 南W / 美W 等）
  - タイム（5F/4F/3F/1F）
  - 追い切り強度・備考

保存先:
  - 生HTML → keibalab/cyokyoRawHtmlData/{race_id}.html
  - パース済みJSON → keibalab/cyokyoData/{race_id}.json

使い方:
  python scrape_cyokyo.py                          # デフォルト設定
  python scrape_cyokyo.py --concurrency 3 --delay 1.5
  python scrape_cyokyo.py --dry-run                # 取得対象の確認のみ
  python scrape_cyokyo.py --retry-failed           # 前回失敗分を再試行
"""

import asyncio
import aiohttp
import argparse
import json
import re
import random
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# 設定
# ---------------------------------------------------------------------------
RAW_HTML_SOURCE_DIR = Path(__file__).parent.parent / "raceRawHtmlData"
RAW_HTML_DIR        = Path(__file__).parent / "cyokyoRawHtmlData"
PARSED_JSON_DIR     = Path(__file__).parent / "cyokyoData"
FAILED_LOG          = Path(__file__).parent / "cyokyo_failed_ids.txt"

BASE_URL = "https://www.keibalab.jp/db/race/{race_id}/cyokyo/"
HEADERS  = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "Referer": "https://www.keibalab.jp/",
}

# keibalab は JRA のみ対応（venue_code 01-10）
JRA_VENUE_CODES = {f"{i:02d}" for i in range(1, 11)}

# ---------------------------------------------------------------------------
# race_id 収集
# ---------------------------------------------------------------------------

def collect_race_ids() -> list[str]:
    all_ids = sorted(p.stem for p in RAW_HTML_SOURCE_DIR.glob("*.html"))
    # keibalab は JRA のみ（地方競馬はページなし）
    jra_ids = [rid for rid in all_ids if rid[4:6] in JRA_VENUE_CODES]
    return jra_ids


def load_failed_ids() -> set[str]:
    if not FAILED_LOG.exists():
        return set()
    return set(FAILED_LOG.read_text().splitlines())


def save_failed_id(race_id: str):
    with open(FAILED_LOG, "a") as f:
        f.write(race_id + "\n")


# ---------------------------------------------------------------------------
# パース（生HTML → JSON）
# ---------------------------------------------------------------------------

def parse_cyokyo_html(html: str, race_id: str) -> dict:
    """
    keibalab 調教評価HTMLから各馬の調教グレード・タイムを抽出する。
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")

    horses = []

    # keibalab の調教テーブル（クラス名は実際のHTMLで確認・調整が必要）
    # 候補: table.cyokyo_list, div.CyokyoTable, #cyokyo_table
    table = (
        soup.select_one("table.cyokyo_list")
        or soup.select_one("table.CyokyoTable")
        or soup.select_one("#cyokyo_table")
        or soup.select_one("table.nk_tb_common")
    )

    if table:
        rows = table.select("tr")
        for row in rows:
            tds = row.find_all("td")
            if len(tds) < 4:
                continue

            h = {}

            # 馬番
            for td in tds[:3]:
                txt = td.get_text(strip=True)
                if re.match(r"^\d{1,2}$", txt):
                    h["horse_number"] = int(txt)
                    break

            # 馬名・horse_id
            for td in tds:
                a = td.select_one("a[href*='/db/horse/']")
                if a:
                    h["horse_name"] = a.get_text(strip=True)
                    m = re.search(r"/db/horse/(\d+)/", a.get("href", ""))
                    if m:
                        h["horse_id"] = m.group(1)
                    break

            # 評価グレード（A/B/C/S 等の単一文字またはSA等）
            for td in tds:
                txt = td.get_text(strip=True)
                cls = " ".join(td.get("class", []))
                if re.match(r"^[SABCD]{1,2}$", txt) or "grade" in cls.lower() or "hyouka" in cls.lower():
                    h["training_grade"] = txt
                    break

            # 調教コース（坂路 / CW / 南W / 美W / ポリ等）
            course_keywords = ["坂路", "CW", "南W", "美W", "ポリ", "芝", "ダ", "障"]
            for td in tds:
                txt = td.get_text(strip=True)
                if any(k in txt for k in course_keywords):
                    h["training_course"] = txt
                    break

            # タイム（数値列: 66.5, 52.3, 38.1, 12.5 のような形式）
            times = []
            for td in tds:
                txt = td.get_text(strip=True)
                if re.match(r"^\d{2}\.\d$", txt):
                    times.append(float(txt))
            if len(times) >= 4:
                h["time_5f"] = times[0]
                h["time_4f"] = times[1]
                h["time_3f"] = times[2]
                h["time_1f"] = times[3]
            elif len(times) == 3:
                h["time_4f"] = times[0]
                h["time_3f"] = times[1]
                h["time_1f"] = times[2]

            # 追い切り強度（一杯/強め/馬なり/手前換等）
            intensity_keywords = ["一杯", "強め", "馬なり", "手前", "余力"]
            for td in tds:
                txt = td.get_text(strip=True)
                if any(k in txt for k in intensity_keywords):
                    h["intensity"] = txt
                    break

            if h.get("horse_name") or h.get("horse_number"):
                horses.append(h)

    return {
        "race_id": race_id,
        "horses": horses,
    }


# ---------------------------------------------------------------------------
# スクレイピング
# ---------------------------------------------------------------------------

async def fetch_one(
    session: aiohttp.ClientSession,
    race_id: str,
    semaphore: asyncio.Semaphore,
    delay: float,
    counter: dict,
) -> bool:
    raw_path    = RAW_HTML_DIR    / f"{race_id}.html"
    parsed_path = PARSED_JSON_DIR / f"{race_id}.json"

    if raw_path.exists() and parsed_path.exists():
        counter["skip"] += 1
        return True

    url = BASE_URL.format(race_id=race_id)

    async with semaphore:
        await asyncio.sleep(delay * random.uniform(0.7, 1.3))
        try:
            async with session.get(
                url, headers=HEADERS, timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                if resp.status == 404:
                    counter["not_found"] += 1
                    return True
                if resp.status != 200:
                    raise aiohttp.ClientError(f"HTTP {resp.status}")

                html = await resp.text(encoding="utf-8", errors="replace")

                raw_path.write_text(html, encoding="utf-8")

                parsed = parse_cyokyo_html(html, race_id)
                parsed_path.write_text(
                    json.dumps(parsed, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )

                counter["success"] += 1
                total = counter["success"] + counter["fail"] + counter["not_found"]
                if total % 100 == 0 or total <= 10:
                    print(
                        f"  ✅ [{total}/{counter['total']}] {race_id}"
                        f"  horses={len(parsed['horses'])}",
                        flush=True,
                    )
                return True

        except Exception as e:
            counter["fail"] += 1
            save_failed_id(race_id)
            total = counter["success"] + counter["fail"] + counter["not_found"]
            print(f"  ❌ [{total}/{counter['total']}] {race_id}: {e}", flush=True)
            return False


async def run(concurrency: int, delay: float, retry_failed: bool, dry_run: bool):
    RAW_HTML_DIR.mkdir(parents=True, exist_ok=True)
    PARSED_JSON_DIR.mkdir(parents=True, exist_ok=True)

    print("📂 race_id を収集中（JRAのみ）...")
    all_ids = collect_race_ids()
    print(f"  総race_id数（JRA）: {len(all_ids)}")

    existing_raw    = {p.stem for p in RAW_HTML_DIR.glob("*.html")}
    existing_parsed = {p.stem for p in PARSED_JSON_DIR.glob("*.json")}
    existing        = existing_raw & existing_parsed
    pending         = [rid for rid in all_ids if rid not in existing]

    if retry_failed and FAILED_LOG.exists():
        failed = load_failed_ids()
        retry  = [rid for rid in failed if rid not in existing]
        pending = list(set(pending + retry))
        print(f"  再試行対象: {len(retry)} 件")

    print(f"  取得済み: {len(existing)} 件  残り: {len(pending)} 件")

    if dry_run:
        print("\n[dry-run] 実際の取得はしません。")
        return

    if not pending:
        print("✅ すべて取得済みです。")
        return

    counter = {
        "success": 0, "fail": 0, "skip": 0, "not_found": 0,
        "total": len(pending),
    }

    est_min = len(pending) * delay / concurrency / 60
    print(f"\n🚀 取得開始: {len(pending)} 件 / 並列{concurrency} / 遅延{delay}s → 推定{est_min:.0f}分\n")

    start = time.time()
    semaphore = asyncio.Semaphore(concurrency)
    connector = aiohttp.TCPConnector(limit=concurrency * 2, ssl=False)

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [
            fetch_one(session, rid, semaphore, delay, counter)
            for rid in pending
        ]
        await asyncio.gather(*tasks)

    elapsed = time.time() - start
    print(f"\n✅ 完了: 成功={counter['success']} 失敗={counter['fail']} "
          f"404={counter['not_found']} スキップ={counter['skip']}  "
          f"経過{elapsed/60:.1f}分")


# ---------------------------------------------------------------------------
# エントリポイント
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="keibalab 調教評価スクレイパー")
    parser.add_argument("--concurrency",  type=int,   default=3,    help="並列数（デフォルト3）")
    parser.add_argument("--delay",        type=float, default=1.5,  help="リクエスト間隔秒（デフォルト1.5）")
    parser.add_argument("--retry-failed", action="store_true",       help="前回失敗分を再試行")
    parser.add_argument("--dry-run",      action="store_true",       help="取得対象の確認のみ")
    args = parser.parse_args()

    asyncio.run(run(args.concurrency, args.delay, args.retry_failed, args.dry_run))


if __name__ == "__main__":
    main()
