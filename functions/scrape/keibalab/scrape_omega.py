"""
keibalab 出馬表ページ（Ω指数・α/β/Ω評価）スクレイパー

取得データ:
  - Ω指数（keibalab独自の総合評価スコア）
  - α/β/Ω マーカー（keibalab の予想印）
  - 馬名・馬番・枠番・騎手・斤量

race_id 変換:
  netkeiba形式: YYYYVVRRDDHH（年・会場・開催・日・レース番号）
  keibalab形式: YYYYMMDDVVHH（年月日・会場・レース番号）
  → raceRawHtmlData のHTMLタイトルから実日付を取得して変換

保存先:
  - 生HTML → keibalab/omegaRawHtmlData/{keibalab_race_id}.html
  - パース済みJSON → keibalab/omegaData/{netkeiba_race_id}.json

使い方:
  python scrape_omega.py                         # デフォルト設定
  python scrape_omega.py --concurrency 3 --delay 1.5
  python scrape_omega.py --dry-run               # 取得対象の確認のみ
  python scrape_omega.py --retry-failed          # 前回失敗分を再試行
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
RAW_HTML_DIR        = Path(__file__).parent / "omegaRawHtmlData"
PARSED_JSON_DIR     = Path(__file__).parent / "omegaData"
FAILED_LOG          = Path(__file__).parent / "omega_failed_ids.txt"
ID_MAP_CACHE        = Path(__file__).parent / "netkeiba_to_keibalab_id.json"

BASE_URL = "https://www.keibalab.jp/db/race/{keibalab_id}/syutsuba.html"
HEADERS  = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/124.0.0.0 Safari/537.36",
    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
    "Referer": "https://www.keibalab.jp/",
}

JRA_VENUE_CODES = {f"{i:02d}" for i in range(1, 11)}

# ---------------------------------------------------------------------------
# race_id 変換（netkeiba → keibalab）
# ---------------------------------------------------------------------------

def extract_date_from_html(html: str) -> str | None:
    """HTMLタイトルから 'YYYY年MM月DD日' を抽出して 'YYYYMMDD' を返す。"""
    m = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", html[:3000])
    if m:
        return f"{m.group(1)}{m.group(2).zfill(2)}{m.group(3).zfill(2)}"
    return None


def build_id_map(force: bool = False) -> dict[str, str]:
    """
    raceRawHtmlData の各JRAファイルから日付を抽出し、
    {netkeiba_race_id: keibalab_race_id} マッピングを生成する。
    キャッシュ済みなら再利用。
    """
    if not force and ID_MAP_CACHE.exists():
        print(f"📂 ID変換マップを読み込み中: {ID_MAP_CACHE}")
        with open(ID_MAP_CACHE) as f:
            return json.load(f)

    print("🔨 ID変換マップを構築中（初回のみ数分かかります）...")
    id_map = {}
    html_files = sorted(
        p for p in RAW_HTML_SOURCE_DIR.glob("*.html")
        if p.stem[4:6] in JRA_VENUE_CODES
    )
    print(f"  対象JRAファイル: {len(html_files)} 件")

    for i, p in enumerate(html_files):
        nk_id = p.stem  # netkeiba race_id (12桁)
        venue   = nk_id[4:6]
        race_num = nk_id[10:12]

        try:
            # ファイルの先頭3KB だけ読んで日付を取得
            with open(p, encoding="utf-8", errors="replace") as f:
                html_head = f.read(3000)
            date_str = extract_date_from_html(html_head)
            if date_str:
                kl_id = f"{date_str}{venue}{race_num}"
                id_map[nk_id] = kl_id
        except Exception:
            pass

        if (i + 1) % 2000 == 0:
            print(f"  {i+1}/{len(html_files)} 処理中...", flush=True)

    print(f"  変換成功: {len(id_map)}/{len(html_files)} 件")
    ID_MAP_CACHE.write_text(json.dumps(id_map, ensure_ascii=False, indent=2))
    print(f"  保存: {ID_MAP_CACHE}")
    return id_map


# ---------------------------------------------------------------------------
# パース（生HTML → JSON）
# ---------------------------------------------------------------------------

def parse_syutsuba_html(html: str, nk_race_id: str, kl_race_id: str) -> dict:
    """keibalab 出馬表ページからΩ指数・α/β/Ωマーカーを抽出する。"""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")

    horses = []
    table = soup.find("table")
    if not table:
        return {"race_id": nk_race_id, "keibalab_race_id": kl_race_id, "horses": []}

    rows = table.find_all("tr")
    for row in rows[1:]:  # ヘッダー行をスキップ
        tds = row.find_all("td")
        if len(tds) < 5:
            continue

        texts = [td.get_text(strip=True) for td in tds]

        h = {}

        # 枠番（1桁の数字）
        if re.match(r"^\d{1,2}$", texts[0]):
            h["frame_number"] = int(texts[0])

        # 馬番
        if len(texts) > 1 and re.match(r"^\d{1,2}$", texts[1]):
            h["horse_number"] = int(texts[1])

        # α, β, Ωマーカー（..., ◎, ○, ▲, △, ☆, 注 etc.）
        marker_pos = 2  # 3列目（マイ印）
        if len(texts) > marker_pos:
            h["my_mark"] = texts[marker_pos] if texts[marker_pos] not in ("", "---◎○▲☆△消") else None

        # 馬名
        if len(texts) > 3:
            h["horse_name"] = texts[3]

        # α
        if len(texts) > 4:
            h["alpha"] = texts[4] if texts[4] not in ("", "…", "---") else None

        # β
        if len(texts) > 5:
            h["beta"] = texts[5] if texts[5] not in ("", "…", "---") else None

        # Ω
        if len(texts) > 6:
            h["omega"] = texts[6] if texts[6] not in ("", "…", "---") else None

        # Ω指数（数値）
        if len(texts) > 7:
            try:
                h["omega_score"] = int(texts[7])
            except ValueError:
                h["omega_score"] = None

        # 性齢
        if len(texts) > 9:
            barei = texts[9]
            m = re.match(r"([牡牝騸セ])(\d+)", barei)
            if m:
                h["sex"] = m.group(1)
                h["age"] = int(m.group(2))

        # 斤量
        if len(texts) > 10:
            try:
                h["weight_carried"] = float(texts[10])
            except ValueError:
                pass

        # 騎手
        if len(texts) > 11:
            h["jockey_name"] = texts[11]

        # horse_id（aタグから）
        for td in tds:
            a = td.select_one("a[href*='/db/horse/']")
            if a:
                m_id = re.search(r"/db/horse/(\d+)/", a.get("href", ""))
                if m_id:
                    h["horse_id"] = m_id.group(1)
                break

        if h.get("horse_name") or h.get("horse_number"):
            horses.append(h)

    return {
        "race_id": nk_race_id,
        "keibalab_race_id": kl_race_id,
        "horses": horses,
    }


# ---------------------------------------------------------------------------
# スクレイピング
# ---------------------------------------------------------------------------

def load_failed_ids() -> set[str]:
    if not FAILED_LOG.exists():
        return set()
    return set(FAILED_LOG.read_text().splitlines())


def save_failed_id(nk_id: str):
    with open(FAILED_LOG, "a") as f:
        f.write(nk_id + "\n")


async def fetch_one(
    session: aiohttp.ClientSession,
    nk_id: str,
    kl_id: str,
    semaphore: asyncio.Semaphore,
    delay: float,
    counter: dict,
) -> bool:
    raw_path    = RAW_HTML_DIR    / f"{kl_id}.html"
    parsed_path = PARSED_JSON_DIR / f"{nk_id}.json"

    if raw_path.exists() and parsed_path.exists():
        counter["skip"] += 1
        return True

    url = BASE_URL.format(keibalab_id=kl_id)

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

                parsed = parse_syutsuba_html(html, nk_id, kl_id)
                parsed_path.write_text(
                    json.dumps(parsed, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )

                counter["success"] += 1
                total = counter["success"] + counter["fail"] + counter["not_found"]
                if total % 100 == 0 or total <= 10:
                    print(
                        f"  ✅ [{total}/{counter['total']}] {nk_id} → {kl_id}"
                        f"  horses={len(parsed['horses'])}",
                        flush=True,
                    )
                return True

        except Exception as e:
            counter["fail"] += 1
            save_failed_id(nk_id)
            total = counter["success"] + counter["fail"] + counter["not_found"]
            print(f"  ❌ [{total}/{counter['total']}] {nk_id}: {e}", flush=True)
            return False


async def run(concurrency: int, delay: float, retry_failed: bool, dry_run: bool, limit: int = 0):
    RAW_HTML_DIR.mkdir(parents=True, exist_ok=True)
    PARSED_JSON_DIR.mkdir(parents=True, exist_ok=True)

    id_map = build_id_map()
    print(f"\n📂 対象: {len(id_map)} 件（JRAのみ）")

    existing_parsed = {p.stem for p in PARSED_JSON_DIR.glob("*.json")}
    pending = [(nk, kl) for nk, kl in id_map.items() if nk not in existing_parsed]

    if retry_failed and FAILED_LOG.exists():
        failed = load_failed_ids()
        retry_ids = {nk for nk in failed if nk not in existing_parsed}
        extra = [(nk, id_map[nk]) for nk in retry_ids if nk in id_map]
        pending = list({nk: kl for nk, kl in pending + extra}.items())
        print(f"  再試行対象: {len(extra)} 件")

    print(f"  取得済み: {len(existing_parsed)} 件  残り: {len(pending)} 件")

    if dry_run:
        print("\n[dry-run] 実際の取得はしません。")
        if pending:
            print(f"  サンプル: {pending[:3]}")
        return

    if not pending:
        print("✅ すべて取得済みです。")
        return

    if limit > 0:
        pending = pending[:limit]
        print(f"  [--limit] 先頭{limit}件のみ取得")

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
            fetch_one(session, nk, kl, semaphore, delay, counter)
            for nk, kl in pending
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
    parser = argparse.ArgumentParser(description="keibalab Ω指数スクレイパー")
    parser.add_argument("--concurrency",  type=int,   default=3,   help="並列数（デフォルト3）")
    parser.add_argument("--delay",        type=float, default=1.5, help="リクエスト間隔秒（デフォルト1.5）")
    parser.add_argument("--retry-failed", action="store_true",      help="前回失敗分を再試行")
    parser.add_argument("--dry-run",      action="store_true",      help="取得対象の確認のみ")
    parser.add_argument("--rebuild-map",  action="store_true",      help="ID変換マップを再構築")
    parser.add_argument("--limit",        type=int,   default=0,   help="取得件数上限（テスト用）")
    args = parser.parse_args()

    if args.rebuild_map:
        build_id_map(force=True)
        return

    asyncio.run(run(args.concurrency, args.delay, args.retry_failed, args.dry_run, args.limit))


if __name__ == "__main__":
    main()
