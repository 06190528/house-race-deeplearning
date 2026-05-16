"""
netkeiba 血統スクレイパー（生HTML逐次保存版）

data/{horse_id}.html に生HTMLを保存。kill しても途中再開可能。
パースは parse_pedigree.py で別途実行する。

使い方:
  python functions/scrape/netkeiba/scrape_pedigree.py
  python functions/scrape/netkeiba/scrape_pedigree.py --concurrency 30 --delay 0.5
  python functions/scrape/netkeiba/scrape_pedigree.py --dry-run
"""

import asyncio
import aiohttp
import argparse
import json
import glob
import random
from pathlib import Path

RACE_DATA_DIR = Path(__file__).parent.parent / "racedata"
KEIBALAB_JSON = Path(__file__).parent.parent / "keibalab" / "pedigree.json"
OUTPUT_DIR    = Path(__file__).parent / "data"
FAILED_LOG    = Path(__file__).parent / "failed_ids.txt"
BASE_URL      = "https://db.netkeiba.com/horse/ped/{horse_id}/"
HEADERS       = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "Referer": "https://db.netkeiba.com/",
}


def collect_horse_ids() -> list[str]:
    horse_ids = set()
    for path in glob.glob(str(RACE_DATA_DIR / "*.json")):
        try:
            with open(path) as f:
                d = json.load(f)
            for h in d.get("horses", []):
                hid = h.get("horse_id")
                if hid:
                    horse_ids.add(str(hid))
        except Exception:
            pass
    return sorted(horse_ids)


def load_keibalab_ids() -> set[str]:
    if not KEIBALAB_JSON.exists():
        return set()
    with open(KEIBALAB_JSON) as f:
        return set(json.load(f).keys())


def load_failed_ids() -> set[str]:
    if not FAILED_LOG.exists():
        return set()
    return set(FAILED_LOG.read_text().splitlines())


def save_failed_ids(ids: set[str]):
    FAILED_LOG.write_text("\n".join(sorted(ids)))


async def fetch_one(session: aiohttp.ClientSession, horse_id: str,
                    delay: float, semaphore: asyncio.Semaphore) -> tuple[str, str | None]:
    """(horse_id, html | None) を返す。404 は空文字列。"""
    url = BASE_URL.format(horse_id=horse_id)
    async with semaphore:
        await asyncio.sleep(random.uniform(delay * 0.5, delay * 1.5))
        try:
            async with session.get(url, headers=HEADERS,
                                   timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status == 404:
                    return horse_id, ""          # 404: データなし
                if resp.status != 200:
                    return horse_id, None        # エラー: リトライ対象
                raw = await resp.read()
                for enc in ("euc-jp", "utf-8", "cp932"):
                    try:
                        return horse_id, raw.decode(enc)
                    except UnicodeDecodeError:
                        continue
                return horse_id, raw.decode("utf-8", errors="replace")
        except Exception:
            return horse_id, None


async def run(targets: list[str], concurrency: int, delay: float) -> tuple[int, set[str]]:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    semaphore = asyncio.Semaphore(concurrency)
    saved  = 0
    failed: set[str] = set()

    connector = aiohttp.TCPConnector(limit=concurrency)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [fetch_one(session, hid, delay, semaphore) for hid in targets]
        done = 0
        for coro in asyncio.as_completed(tasks):
            horse_id, html = await coro
            done += 1
            if html is None:
                failed.add(horse_id)
            else:
                # 空文字列（404）も .html として保存してスキップ扱いに
                (OUTPUT_DIR / f"{horse_id}.html").write_text(html, encoding="utf-8")
                saved += 1
            if done % 100 == 0 or done == len(tasks):
                print(f"  進捗: {done}/{len(tasks)}  保存: {saved}  失敗: {len(failed)}", flush=True)

    return saved, failed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--concurrency", type=int,   default=30)
    parser.add_argument("--delay",       type=float, default=0.5)
    parser.add_argument("--dry-run",     action="store_true")
    args = parser.parse_args()

    print("horse_id 収集中...")
    all_ids      = set(collect_horse_ids())
    keibalab_ids = load_keibalab_ids()
    saved_ids    = {p.stem for p in OUTPUT_DIR.glob("*.html")} if OUTPUT_DIR.exists() else set()
    failed_ids   = load_failed_ids()

    # 保存済み（失敗除く）はスキップ、失敗分は再試行
    done_ids = saved_ids - failed_ids
    targets  = sorted((all_ids - keibalab_ids - done_ids) | (all_ids & failed_ids))

    print(f"  全 horse_id    : {len(all_ids):,}")
    print(f"  keibalab 済み  : {len(keibalab_ids):,}")
    print(f"  HTML 保存済み  : {len(done_ids):,}")
    print(f"  取得対象       : {len(targets):,}")

    if args.dry_run or not targets:
        print("--dry-run: 実行せず終了" if args.dry_run else "取得対象なし")
        return

    print(f"\nスクレイピング開始 (concurrency={args.concurrency}, delay={args.delay}s)...\n")
    saved, new_failed = asyncio.run(run(targets, args.concurrency, args.delay))

    updated_failed = (failed_ids | new_failed) - saved_ids
    save_failed_ids(updated_failed)

    print(f"\n{'='*50}")
    print(f"完了: 保存={saved:,}  失敗={len(new_failed):,}")
    print(f"次のステップ: python functions/scrape/netkeiba/parse_pedigree.py")
    print(f"{'='*50}")


if __name__ == "__main__":
    main()
