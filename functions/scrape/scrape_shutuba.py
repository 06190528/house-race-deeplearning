"""
netkeiba 出馬表ページ スクレイパー

取得データ:
  - 朝オッズ（morning_odds）
  - 当日馬体重（horse_weight）
  - 枠番・馬番・馬名・騎手・斤量
  - 人気（morning_popularity）

保存先:
  - 生HTML → shutubaRawHtmlData/{race_id}.html
  - パース済みJSON → shutubaData/{race_id}.json

使い方:
  python scrape_shutuba.py                          # デフォルト設定
  python scrape_shutuba.py --concurrency 3 --delay 2.0
  python scrape_shutuba.py --dry-run                # 取得対象の確認のみ
  python scrape_shutuba.py --retry-failed           # 前回失敗分を再試行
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
RAW_HTML_SOURCE_DIR = Path(__file__).parent / "raceRawHtmlData"   # race_id 収集元
RAW_HTML_DIR        = Path(__file__).parent / "shutubaRawHtmlData"
PARSED_JSON_DIR     = Path(__file__).parent / "shutubaData"
FAILED_LOG          = Path(__file__).parent / "shutuba_failed_ids.txt"

BASE_URL = "https://race.netkeiba.com/race/shutuba.html?race_id={race_id}"
HEADERS  = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "Referer": "https://race.netkeiba.com/",
}

# ---------------------------------------------------------------------------
# race_id 収集
# ---------------------------------------------------------------------------

def collect_race_ids() -> list[str]:
    return sorted(p.stem for p in RAW_HTML_SOURCE_DIR.glob("*.html"))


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

def parse_shutuba_html(html: str, race_id: str) -> dict:
    """
    出馬表HTMLから朝オッズ・当日馬体重・馬番等を抽出する。
    各フィールドが取れない場合は None を入れてスキップしない（後でパースし直せるよう）。
    """
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")

    # レース名・条件
    race_name = None
    for sel in ["h1.RaceName", "div.RaceName", "h1"]:
        tag = soup.select_one(sel)
        if tag:
            race_name = tag.get_text(strip=True)
            break

    # 出馬表テーブル
    table = soup.select_one("table.Shutuba_Table, table#shutuba_table")

    horses = []
    if table:
        for row in table.select("tr.HorseList, tr.Umaban"):
            h = {}

            # 枠番
            waku = row.select_one("td.Waku, td.Num .Waku1, td.Num div[class^='Waku']")
            if waku:
                h["frame_number"] = _to_int(waku.get_text(strip=True))

            # 馬番
            num_tds = row.select("td.Num")
            if len(num_tds) >= 2:
                h["horse_number"] = _to_int(num_tds[1].get_text(strip=True))
            elif len(num_tds) == 1:
                h["horse_number"] = _to_int(num_tds[0].get_text(strip=True))

            # 馬名・horse_id
            horse_link = row.select_one("td.HorseName a, td.Horse_Info a")
            if horse_link:
                h["horse_name"] = horse_link.get_text(strip=True)
                href = horse_link.get("href", "")
                m = re.search(r"/horse/(\d+)/", href)
                if m:
                    h["horse_id"] = m.group(1)

            # 性齢・斤量
            tds = row.find_all("td")
            for td in tds:
                cls = " ".join(td.get("class", []))
                txt = td.get_text(strip=True)

                if "Barei" in cls or "Age" in cls:
                    # 例: "牡3" → sex="牡", age=3
                    m = re.match(r"([牡牝騸セ])(\d+)", txt)
                    if m:
                        h["sex"] = m.group(1)
                        h["age"] = int(m.group(2))

                elif "Jockey" in cls or "Kishu" in cls:
                    jockey_link = td.select_one("a")
                    if jockey_link:
                        h["jockey_name"] = jockey_link.get_text(strip=True)
                        href = jockey_link.get("href", "")
                        mj = re.search(r"/jockey/(\w+)/", href)
                        if mj:
                            h["jockey_id"] = mj.group(1)

                elif "Weight" in cls or "Txt_C" in cls:
                    # 馬体重: "460 (+2)" or "460(+2)"
                    mw = re.match(r"(\d+)\s*[(\[（]?([+-]?\d+)", txt)
                    if mw:
                        h["horse_weight"] = int(mw.group(1))
                        h["weight_change"] = int(mw.group(2))

                elif "Odds" in cls:
                    h["morning_odds"] = _to_float(txt)

                elif "Popular" in cls or "Ninki" in cls:
                    h["morning_popularity"] = _to_int(txt)

            if h:
                horses.append(h)

    return {
        "race_id": race_id,
        "race_name": race_name,
        "horses": horses,
    }


def _to_int(s: str):
    try:
        return int(s.replace(",", "").strip())
    except Exception:
        return None


def _to_float(s: str):
    try:
        return float(s.replace(",", "").strip())
    except Exception:
        return None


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
    raw_path    = RAW_HTML_DIR  / f"{race_id}.html"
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

                raw_bytes = await resp.read()
                # EUC-JP でデコード（netkeiba 標準）
                html = raw_bytes.decode("euc-jp", errors="replace")

                raw_path.write_text(html, encoding="utf-8")

                # パースして JSON 保存
                parsed = parse_shutuba_html(html, race_id)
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

    print("📂 race_id を収集中...")
    all_ids = collect_race_ids()
    print(f"  総race_id数: {len(all_ids)}")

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
    parser = argparse.ArgumentParser(description="netkeiba 出馬表スクレイパー")
    parser.add_argument("--concurrency",   type=int,   default=3,     help="並列数（デフォルト3）")
    parser.add_argument("--delay",         type=float, default=2.0,   help="リクエスト間隔秒（デフォルト2.0）")
    parser.add_argument("--retry-failed",  action="store_true",        help="前回失敗分を再試行")
    parser.add_argument("--dry-run",       action="store_true",        help="取得対象の確認のみ")
    args = parser.parse_args()

    asyncio.run(run(args.concurrency, args.delay, args.retry_failed, args.dry_run))


if __name__ == "__main__":
    main()
