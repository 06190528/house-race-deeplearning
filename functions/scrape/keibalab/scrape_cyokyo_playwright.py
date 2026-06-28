"""
keibalab 調教評価ページ スクレイパー（Playwright版）

JS動的レンダリングされた調教データを取得するため、ヘッドレス Chromium を使用する。
複数タブを並列で開いて効率的に取得する。

取得データ:
  - 調教評価グレード（S/A/B/C 等）
  - 調教コース（坂路 / CW / 南W / 美W 等）
  - タイム（5F/4F/3F/1F）
  - 追い切り強度（一杯 / 強め / 馬なり 等）
  - 馬番・馬名・horse_id

保存先:
  - 生HTML（JS実行後）→ keibalab/cyokyoRawHtmlData/{netkeiba_race_id}.html
  - パース済みJSON    → keibalab/cyokyoData/{netkeiba_race_id}.json

使い方:
  python scrape_cyokyo_playwright.py                 # デフォルト（並列5）
  python scrape_cyokyo_playwright.py --concurrency 8
  python scrape_cyokyo_playwright.py --limit 3       # テスト: 3件のみ
  python scrape_cyokyo_playwright.py --retry-failed  # 前回失敗分を再試行
  python scrape_cyokyo_playwright.py --save-html     # 生HTMLも保存（デバッグ用）
"""

import asyncio
import argparse
import json
import re
import time
from pathlib import Path
from playwright.async_api import async_playwright, Page

# ---------------------------------------------------------------------------
# 設定
# ---------------------------------------------------------------------------
RAW_HTML_SOURCE_DIR = Path(__file__).parent.parent / "raceRawHtmlData"
RAW_HTML_DIR        = Path(__file__).parent / "cyokyoRawHtmlData"
PARSED_JSON_DIR     = Path(__file__).parent / "cyokyoData"
FAILED_LOG          = Path(__file__).parent / "cyokyo_failed_ids.txt"
ID_MAP_CACHE        = Path(__file__).parent / "netkeiba_to_keibalab_id.json"

BASE_URL = "https://www.keibalab.jp/db/race/{keibalab_id}/cyokyo/"

JRA_VENUE_CODES = {f"{i:02d}" for i in range(1, 11)}

# ---------------------------------------------------------------------------
# ID マップ・race_id 収集
# ---------------------------------------------------------------------------

def load_id_map() -> dict[str, str]:
    if not ID_MAP_CACHE.exists():
        raise FileNotFoundError(f"ID変換マップが見つかりません: {ID_MAP_CACHE}\n"
                                "scrape_omega.py を先に実行してください。")
    with open(ID_MAP_CACHE) as f:
        return json.load(f)


def collect_race_ids(id_map: dict) -> list[str]:
    all_ids = sorted(p.stem for p in RAW_HTML_SOURCE_DIR.glob("*.html"))
    return [rid for rid in all_ids if rid[4:6] in JRA_VENUE_CODES and rid in id_map]


def load_failed_ids() -> set[str]:
    if not FAILED_LOG.exists():
        return set()
    return set(FAILED_LOG.read_text(encoding="utf-8").splitlines())


def save_failed_id(race_id: str):
    with open(FAILED_LOG, "a", encoding="utf-8") as f:
        f.write(race_id + "\n")


# ---------------------------------------------------------------------------
# HTML パース（JS実行後のDOM）
# ---------------------------------------------------------------------------

def parse_cyokyo_html(html: str, race_id: str) -> dict:
    """JS実行後の調教ページHTMLから各馬の調教情報を抽出する。"""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(html, "html.parser")
    horses = []

    # keibalab 調教テーブルを探す（JS実行後のクラス名）
    table = (
        soup.select_one("table.cyokyo_list")
        or soup.select_one("table.CyokyoTable")
        or soup.select_one("#cyokyo_table")
        or soup.select_one("table.nk_tb_common")
        or soup.select_one("table.cyokyoTable")
        or soup.select_one("div.cyokyoWrap table")
        or soup.select_one("div#cyokyoArea table")
        or soup.select_one(".db_h_race_results table")
    )

    if not table:
        # フォールバック: テーブルが1つだけある場合
        all_tables = soup.find_all("table")
        # 行数が多いテーブルを調教テーブルとみなす
        for t in all_tables:
            rows = t.find_all("tr")
            if len(rows) >= 5:
                table = t
                break

    if not table:
        return {"race_id": race_id, "horses": [], "_parse_note": "table_not_found"}

    rows = table.select("tr")
    for row in rows:
        tds = row.find_all("td")
        if len(tds) < 3:
            continue

        h: dict = {}

        # 馬番（1〜18の整数）
        for td in tds[:3]:
            txt = td.get_text(strip=True)
            if re.match(r"^\d{1,2}$", txt) and 1 <= int(txt) <= 18:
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

        # 調教評価グレード（S/A/B/C/SA/AB等）
        for td in tds:
            txt = td.get_text(strip=True)
            cls = " ".join(td.get("class", []))
            if re.match(r"^[SABCD]{1,2}$", txt) or \
               any(k in cls.lower() for k in ("grade", "hyouka", "rank", "eval")):
                h["training_grade"] = txt
                break

        # 調教コース（坂路/CW/南W/美W/ポリ/芝/ダ等）
        course_keywords = ["坂路", "CW", "南W", "美W", "ポリ", "芝", "ダ", "障", "W"]
        for td in tds:
            txt = td.get_text(strip=True)
            if any(k in txt for k in course_keywords) and len(txt) <= 10:
                h["training_course"] = txt
                break

        # タイム（XX.X 形式: 66.5, 52.3, 38.1, 12.5）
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

        # 追い切り強度（一杯/強め/馬なり/手前/余力）
        intensity_keywords = ["一杯", "強め", "馬なり", "手前", "余力"]
        for td in tds:
            txt = td.get_text(strip=True)
            if any(k in txt for k in intensity_keywords):
                h["intensity"] = txt
                break

        if h.get("horse_name") or h.get("horse_number"):
            horses.append(h)

    note = "ok" if horses else "no_data"
    return {"race_id": race_id, "horses": horses, "_parse_note": note}


# ---------------------------------------------------------------------------
# 1レースのスクレイピング
# ---------------------------------------------------------------------------

async def scrape_one(
    page: Page,
    netkeiba_id: str,
    keibalab_id: str,
    save_html: bool,
    counter: dict,
) -> bool:
    url = BASE_URL.format(keibalab_id=keibalab_id)
    parsed_path = PARSED_JSON_DIR / f"{netkeiba_id}.json"

    try:
        # ページ遷移 + ネットワーク待機
        await page.goto(url, wait_until="domcontentloaded", timeout=30_000)

        # JS実行を待つ（動的コンテンツが描画されるまで）
        # 調教テーブルが現れるか、3秒タイムアウト
        try:
            await page.wait_for_selector(
                "table, .cyokyoWrap, #cyokyoArea, .no_data",
                timeout=5_000,
            )
        except Exception:
            pass  # セレクタが見つからなくても処理継続（no_data扱い）

        html = await page.content()

        if save_html:
            (RAW_HTML_DIR / f"{netkeiba_id}.html").write_text(html, encoding="utf-8")

        parsed = parse_cyokyo_html(html, netkeiba_id)
        parsed_path.write_text(
            json.dumps(parsed, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        counter["success"] += 1
        n = counter["success"] + counter["fail"]
        horse_count = len(parsed["horses"])
        note = parsed.get("_parse_note", "")
        if n % 100 == 0 or n <= 5:
            print(
                f"  ✅ [{n}/{counter['total']}] {netkeiba_id} → {keibalab_id}"
                f"  horses={horse_count} ({note})",
                flush=True,
            )
        return True

    except Exception as e:
        counter["fail"] += 1
        save_failed_id(netkeiba_id)
        n = counter["success"] + counter["fail"]
        print(f"  ❌ [{n}/{counter['total']}] {netkeiba_id}: {e}", flush=True)
        return False


# ---------------------------------------------------------------------------
# メイン実行ループ
# ---------------------------------------------------------------------------

async def run(concurrency: int, limit: int, retry_failed: bool, save_html: bool):
    RAW_HTML_DIR.mkdir(parents=True, exist_ok=True)
    PARSED_JSON_DIR.mkdir(parents=True, exist_ok=True)

    print("📂 ID変換マップを読み込み中...")
    id_map = load_id_map()
    print(f"  マップ件数: {len(id_map)}")

    all_ids = collect_race_ids(id_map)
    print(f"  JRA race_id 数: {len(all_ids)}")

    existing = {p.stem for p in PARSED_JSON_DIR.glob("*.json")}
    pending  = [rid for rid in all_ids if rid not in existing]

    if retry_failed and FAILED_LOG.exists():
        failed = load_failed_ids()
        retry  = [rid for rid in failed if rid not in existing]
        pending = list(dict.fromkeys(pending + retry))  # 重複除去・順序保持
        print(f"  再試行対象: {len(retry)} 件")

    if limit > 0:
        pending = pending[:limit]

    print(f"  取得済み: {len(existing)} 件  残り: {len(pending)} 件")

    if not pending:
        print("✅ すべて取得済みです。")
        return

    counter = {"success": 0, "fail": 0, "total": len(pending)}
    est_min = len(pending) * 4 / concurrency / 60  # 1レース約4秒と仮定
    print(f"\n🚀 取得開始: {len(pending)} 件 / 並列{concurrency}タブ → 推定{est_min:.0f}分\n")

    start = time.time()
    semaphore = asyncio.Semaphore(concurrency)

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-blink-features=AutomationControlled",
            ],
        )

        # ページプール: concurrent なタブを semaphore で制限
        async def fetch_one(netkeiba_id: str):
            async with semaphore:
                page = await browser.new_page()
                # ボット検知対策: User-Agent を設定
                await page.set_extra_http_headers({
                    "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
                    "Referer": "https://www.keibalab.jp/",
                })
                try:
                    await scrape_one(
                        page, netkeiba_id, id_map[netkeiba_id], save_html, counter
                    )
                finally:
                    await page.close()

        await asyncio.gather(*[fetch_one(rid) for rid in pending])
        await browser.close()

    elapsed = time.time() - start
    print(f"\n✅ 完了: 成功={counter['success']} 失敗={counter['fail']}  "
          f"経過{elapsed/60:.1f}分")


# ---------------------------------------------------------------------------
# エントリポイント
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="keibalab 調教評価スクレイパー（Playwright版）")
    parser.add_argument("--concurrency",  type=int,   default=5,     help="並列タブ数（デフォルト5）")
    parser.add_argument("--limit",        type=int,   default=0,     help="取得上限（0=全件、テスト用）")
    parser.add_argument("--retry-failed", action="store_true",        help="前回失敗分を再試行")
    parser.add_argument("--save-html",    action="store_true",        help="JS実行後のHTMLも保存（デバッグ用）")
    args = parser.parse_args()

    asyncio.run(run(args.concurrency, args.limit, args.retry_failed, args.save_html))


if __name__ == "__main__":
    main()
