"""
netkeiba 血統HTMLパーサー

data/{horse_id}.html → pedigree_netkeiba.json

出力フォーマット (pedigree_netkeiba.json):
{
  "2020101234": {
    "sire_id":   "2002105535",
    "sire_name": "ディープインパクト",
    "dam_id":    "2008104567",
    "dam_name":  "母の名前",
    "paternal_grandsire_id":   "1989104523",
    "paternal_grandsire_name": "サンデーサイレンス",
    "maternal_sire_id":   "2000103456",
    "maternal_sire_name": "母父の名前"
  },
  ...
}

使い方:
  python functions/scrape/netkeiba/parse_pedigree.py
  python functions/scrape/netkeiba/parse_pedigree.py --force
"""

import re
import json
import argparse
from pathlib import Path

DATA_DIR    = Path(__file__).parent / "data"
OUTPUT_FILE = Path(__file__).parent / "pedigree_netkeiba.json"

# horse_id形式: 10文字の16進数
_HORSE_LINK_RE = re.compile(
    r'<td[^>]*rowspan="(\d+)"[^>]*>.*?'
    r'href="(?:https://db\.netkeiba\.com)?/horse/([0-9a-f]{10})/"[^>]*>([^<\n]+?)\s*</a>',
    re.DOTALL | re.IGNORECASE,
)

# 名前内のタグを除去
_TAG_RE = re.compile(r'<[^>]+>')


def _clean(s: str) -> str:
    return _TAG_RE.sub('', s).strip()


def parse_html(horse_id: str, html: str) -> dict | None:
    """
    HTMLからsire_id, dam_id, paternal_grandsire_id, maternal_sire_idを抽出する。

    netkeiba血統ページのpedigreeテーブルは以下の構造:
    - 4世代表示: 16行 × 4列
    - rowspan=8: 父(Sire) / 母(Dam)  — 列0、2つ
    - rowspan=4: 父父(PatGrandsire) / 父母(PatGranddam) / 母父(MatGrandsire) / 母母(MatGranddam) — 列1、4つ
    - rowspan=2: 曾祖父母 — 列2
    - rowspan=1: 高祖父母 — 列3

    ※5世代表示の場合は全rowspanが2倍になる(16/8/4/2)
    """
    # 血統テーブルを含む部分を抽出(blood_tableクラスまたは最大horse_linkを含むtable)
    table_blocks = re.split(r'<table', html)
    best_block = ""
    best_count = 0
    for block in table_blocks:
        count = len(re.findall(r'/horse/[0-9a-f]{10}/', block))
        if count > best_count:
            best_count = count
            best_block = "<table" + block

    if best_count < 2:
        return None

    # rowspan付きtdからhorse_idと名前を抽出
    matches = _HORSE_LINK_RE.findall(best_block)
    if not matches:
        return None

    # (rowspan, horse_id, name) のリスト
    cells = [(int(rs), hid, _clean(name)) for rs, hid, name in matches
             if hid != horse_id]  # 自分自身のIDを除外

    if not cells:
        return None

    # rowspanの最大値を検出(4世代=8, 5世代=16)
    max_rs = max(c[0] for c in cells)
    sire_level_rs = max_rs      # 父/母のrowspan
    grand_level_rs = max_rs // 2  # 祖父母のrowspan

    # 父/母レベルのセル(rowspan == max_rs)
    sire_dam_cells = [c for c in cells if c[0] == sire_level_rs]
    # 祖父母レベルのセル(rowspan == max_rs // 2)
    grand_cells = [c for c in cells if c[0] == grand_level_rs]

    result: dict = {}

    if len(sire_dam_cells) >= 1:
        _, sid, sname = sire_dam_cells[0]
        result["sire_id"]   = sid
        result["sire_name"] = sname

    if len(sire_dam_cells) >= 2:
        _, did, dname = sire_dam_cells[1]
        result["dam_id"]   = did
        result["dam_name"] = dname

    if len(grand_cells) >= 1:
        _, pgid, pgname = grand_cells[0]
        result["paternal_grandsire_id"]   = pgid
        result["paternal_grandsire_name"] = pgname

    if len(grand_cells) >= 3:
        _, msid, msname = grand_cells[2]
        result["maternal_sire_id"]   = msid
        result["maternal_sire_name"] = msname

    return result if result else None


def main(force: bool = False):
    if OUTPUT_FILE.exists() and not force:
        with open(OUTPUT_FILE, encoding="utf-8") as f:
            existing: dict = json.load(f)
        print(f"既存: {len(existing)} 件")
    else:
        existing = {}

    html_files = sorted(DATA_DIR.glob("*.html"))
    print(f"HTMLファイル: {len(html_files)} 件")

    updated = 0
    skipped = 0
    failed  = 0
    for path in html_files:
        horse_id = path.stem
        if horse_id in existing and not force:
            skipped += 1
            continue
        try:
            html = path.read_text(encoding="utf-8", errors="replace")
            if len(html) < 500:  # 404 等で空
                existing[horse_id] = {}
                updated += 1
                continue
            parsed = parse_html(horse_id, html)
            if parsed:
                existing[horse_id] = parsed
                updated += 1
            else:
                existing[horse_id] = {}
                failed += 1
        except Exception as e:
            print(f"  ERROR {horse_id}: {e}")
            failed += 1

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(existing, f, ensure_ascii=False, indent=2)

    print(f"完了: {updated} 件更新 / {skipped} 件スキップ / {failed} 件失敗")
    print(f"累計: {len(existing)} 件 → {OUTPUT_FILE}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="netkeiba 血統HTMLパーサー")
    parser.add_argument("--force", action="store_true", help="既存データも再パース")
    args = parser.parse_args()
    main(force=args.force)
