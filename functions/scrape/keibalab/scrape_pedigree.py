"""
競馬ラボ 馬ページ（血統・調教タイム）スクレイパー

使い方:
  python scrape_pedigree.py                   # デフォルト設定で実行
  python scrape_pedigree.py --concurrency 3 --delay 2.0   # 並列数3・遅延2秒
  python scrape_pedigree.py --dry-run         # 取得対象の確認のみ

仕様:
  - raceData/*.json から全 horse_id を収集
  - data/{horse_id}.html が存在する場合はスキップ（途中再開対応）
  - 並列 + ランダム遅延でIP制限を回避
  - 取得失敗は failed_ids.txt に記録 → 再実行時に再試行
"""

import asyncio
import aiohttp
import argparse
import json
import glob
import random
import time
from pathlib import Path

# ---------------------------------------------------------------------------
# 設定
# ---------------------------------------------------------------------------
RACE_DATA_DIR  = Path(__file__).parent.parent / "raceData"
OUTPUT_DIR     = Path(__file__).parent / "data"
FAILED_LOG     = Path(__file__).parent / "failed_ids.txt"
BASE_URL       = "https://www.keibalab.jp/db/horse/{horse_id}/"
HEADERS        = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "Referer": "https://www.keibalab.jp/",
}

# ---------------------------------------------------------------------------
# horse_id 収集
# ---------------------------------------------------------------------------

def collect_horse_ids() -> list[str]:
    horse_ids = set()
    for path in glob.glob(str(RACE_DATA_DIR / "*.json")):
        try:
            with open(path) as f:
                data = json.load(f)
            for horse in data.get("horses", []):
                hid = horse.get("horse_id")
                if hid:
                    horse_ids.add(str(hid))
        except Exception:
            pass
    return sorted(horse_ids)


def load_failed_ids() -> set[str]:
    if not FAILED_LOG.exists():
        return set()
    return set(FAILED_LOG.read_text().splitlines())


def save_failed_id(horse_id: str):
    with open(FAILED_LOG, "a") as f:
        f.write(horse_id + "\n")


# ---------------------------------------------------------------------------
# スクレイピング
# ---------------------------------------------------------------------------

async def fetch_one(
    session: aiohttp.ClientSession,
    horse_id: str,
    semaphore: asyncio.Semaphore,
    delay: float,
    counter: dict,
) -> bool:
    out_path = OUTPUT_DIR / f"{horse_id}.html"

    # 取得済みスキップ
    if out_path.exists():
        counter["skip"] += 1
        return True

    url = BASE_URL.format(horse_id=horse_id)

    async with semaphore:
        # ランダム遅延（delay ± 30%）
        await asyncio.sleep(delay * random.uniform(0.7, 1.3))
        try:
            async with session.get(url, headers=HEADERS, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                if resp.status == 404:
                    counter["not_found"] += 1
                    return True  # 存在しない馬はスキップ
                if resp.status != 200:
                    raise aiohttp.ClientError(f"HTTP {resp.status}")
                html = await resp.text(encoding="utf-8", errors="replace")
                out_path.write_text(html, encoding="utf-8")
                counter["success"] += 1
                total = counter["success"] + counter["fail"] + counter["not_found"]
                print(f"  ✅ [{total}/{counter['total']}] {horse_id}", flush=True)
                return True
        except Exception as e:
            counter["fail"] += 1
            save_failed_id(horse_id)
            total = counter["success"] + counter["fail"] + counter["not_found"]
            print(f"  ❌ [{total}/{counter['total']}] {horse_id}: {e}", flush=True)
            return False


async def run(concurrency: int, delay: float, retry_failed: bool, dry_run: bool):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print("📂 horse_id を収集中...")
    all_ids = collect_horse_ids()
    print(f"  総horse_id数: {len(all_ids)}")

    # 取得済みをスキップ
    existing = {p.stem for p in OUTPUT_DIR.glob("*.html")}
    pending = [hid for hid in all_ids if hid not in existing]

    # 失敗済みを再試行
    if retry_failed and FAILED_LOG.exists():
        failed = load_failed_ids()
        retry = [hid for hid in failed if hid not in existing]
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

    start = time.time()
    semaphore = asyncio.Semaphore(concurrency)

    # 予想時間を表示
    est_min = len(pending) * delay / concurrency / 60
    print(f"\n🚀 取得開始: {len(pending)} 件 / 並列{concurrency} / 遅延{delay}s → 推定{est_min:.0f}分\n")

    connector = aiohttp.TCPConnector(limit=concurrency * 2, ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [
            fetch_one(session, hid, semaphore, delay, counter)
            for hid in pending
        ]
        await asyncio.gather(*tasks)

    elapsed = time.time() - start
    print(f"\n{'='*50}")
    print(f"完了: {elapsed/60:.1f}分")
    print(f"  成功: {counter['success']}  失敗: {counter['fail']}  "
          f"404: {counter['not_found']}  スキップ: {counter['skip']}")
    if counter["fail"] > 0:
        print(f"  失敗リスト: {FAILED_LOG}")
    print(f"{'='*50}")


# ---------------------------------------------------------------------------
# エントリポイント
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="競馬ラボ 血統HTMLスクレイパー")
    parser.add_argument("--concurrency", type=int, default=3,
                        help="並列リクエスト数（デフォルト: 3）")
    parser.add_argument("--delay",       type=float, default=2.0,
                        help="リクエスト間隔（秒、デフォルト: 2.0）")
    parser.add_argument("--retry-failed", action="store_true",
                        help="failed_ids.txt の馬を再試行")
    parser.add_argument("--dry-run",     action="store_true",
                        help="取得対象の確認のみ（実取得しない）")
    args = parser.parse_args()

    asyncio.run(run(
        concurrency=args.concurrency,
        delay=args.delay,
        retry_failed=args.retry_failed,
        dry_run=args.dry_run,
    ))
