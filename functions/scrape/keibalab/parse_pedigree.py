"""
競馬ラボ 血統HTMLパーサー

data/{horse_id}.html → pedigree.json

出力フォーマット (pedigree.json):
{
  "2000105812": {
    "birth_date": "2000年04月14日",
    "coat_color": "鹿毛",
    "bloodline_family": "Royal Charger系",
    "career": "0戦0勝[0-0-0-0]",
    "earnings": 0,
    "sire_id": "11201490",
    "sire_name": "クラカゲオー",
    "sire_bloodline": "Royal Charger系",
    "dam_id": "12223865",
    "dam_name": "クラネバダンサー",
    "paternal_grandsire_id": "11200656",
    "paternal_grandsire_name": "コトノアサブキ",
    "paternal_grandsire_bloodline": "Royal Charger系",
    "maternal_sire_id": "11200472",
    "maternal_sire_name": "ネヴアーダンス",
    "maternal_sire_bloodline": "Never Bend系"
  },
  ...
}
"""

import json
import re
import glob
import argparse
from pathlib import Path

DATA_DIR    = Path(__file__).parent / "data"
OUTPUT_FILE = Path(__file__).parent / "pedigree.json"


def parse_html(horse_id: str, html: str) -> dict:
    result = {"horse_id": horse_id}

    tables = re.findall(r'<table[^>]*>(.*?)</table>', html, re.DOTALL)
    if not tables:
        return result

    # ----------------------------------------------------------------
    # Table 0: 基本情報
    # ----------------------------------------------------------------
    t0 = tables[0]
    basic_rows = re.findall(r'<th[^>]*>([^<]+)</th>\s*<td[^>]*>(.*?)</td>', t0, re.DOTALL)
    for th, td in basic_rows:
        key = th.strip()
        val = re.sub(r'<[^>]+>', '', td).strip()
        val = re.sub(r'\s+', ' ', val).strip()
        if key == "生年月日":
            # "2000年04月14日 (牝26歳)" → "2000年04月14日"
            result["birth_date"] = val.split("(")[0].strip()
        elif key == "毛色":
            result["coat_color"] = val
        elif key == "系統":
            result["bloodline_family"] = val
        elif key == "中央獲得賞金":
            # "3327万0000円" → int
            nums = re.sub(r'[^\d]', '', val)
            result["earnings"] = int(nums) if nums else 0
        elif key == "通算成績":
            result["career"] = val

    # ----------------------------------------------------------------
    # Table 1: 血統表
    # rowspan="4" → 父・母（左列）
    # rowspan="2" → 父父・父母・母父・母母（中列）
    # ----------------------------------------------------------------
    if len(tables) < 2:
        return result

    t1 = tables[1]

    # rowspan=4 の breed リンク（父・母 の順）
    r4 = re.findall(
        r'rowspan="4"[^>]*>.*?href="/db/breed/(\d+)/".*?'
        r'(?:<span[^>]*>([^<]+)</span>|>([^<\n]+))\s*<br />\(([^)]+)\)',
        t1, re.DOTALL
    )
    # 名前は span があればspan内、なければ直接テキスト
    def extract_r(m):
        return m[0], (m[1] or m[2]).strip(), m[3]

    r4_parsed = [extract_r(m) for m in r4]

    # rowspan=2 の breed リンク（父父・父母・母父・母母 の順）
    r2 = re.findall(
        r'rowspan="2"[^>]*>.*?href="/db/breed/(\d+)/".*?'
        r'(?:<span[^>]*>([^<]+)</span>|>([^<\n]+))\s*(?:<br />)?\(([^)]+)\)',
        t1, re.DOTALL
    )
    r2_parsed = [extract_r(m) for m in r2]

    # 父
    if len(r4_parsed) > 0:
        bid, name, bline = r4_parsed[0]
        result["sire_id"]        = bid
        result["sire_name"]      = name
        result["sire_bloodline"] = bline

    # 母
    if len(r4_parsed) > 1:
        bid, name, _ = r4_parsed[1]
        result["dam_id"]   = bid
        result["dam_name"] = name

    # 父父
    if len(r2_parsed) > 0:
        bid, name, bline = r2_parsed[0]
        result["paternal_grandsire_id"]        = bid
        result["paternal_grandsire_name"]      = name
        result["paternal_grandsire_bloodline"] = bline

    # 母父（r2_parsedの3番目: 父父・父母・母父・母母）
    if len(r2_parsed) > 2:
        bid, name, bline = r2_parsed[2]
        result["maternal_sire_id"]        = bid
        result["maternal_sire_name"]      = name
        result["maternal_sire_bloodline"] = bline

    return result


def main(force: bool = False):
    # 既存データをロード
    if OUTPUT_FILE.exists() and not force:
        with open(OUTPUT_FILE) as f:
            existing = json.load(f)
        print(f"既存: {len(existing)} 件")
    else:
        existing = {}

    html_files = sorted(DATA_DIR.glob("*.html"))
    print(f"HTMLファイル: {len(html_files)} 件")

    updated = 0
    for path in html_files:
        horse_id = path.stem
        if horse_id in existing and not force:
            continue
        try:
            html = path.read_text(encoding="utf-8", errors="replace")
            parsed = parse_html(horse_id, html)
            existing[horse_id] = parsed
            updated += 1
        except Exception as e:
            print(f"  ⚠️  {horse_id}: {e}")

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(existing, f, ensure_ascii=False, indent=2)

    print(f"✅ パース完了: {updated} 件更新 / 累計 {len(existing)} 件 → {OUTPUT_FILE}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="競馬ラボ 血統HTMLパーサー")
    parser.add_argument("--force", action="store_true", help="既存データも再パース")
    args = parser.parse_args()
    main(force=args.force)
