"""
既存の raceRawHtmlData/*.html からレース格を抽出して
data/race_grades.json に保存する。

レース格スコア（JRA）:
  0: 新馬
  1: 未勝利
  2: 1勝クラス（旧500万）
  3: 2勝クラス（旧1000万）
  4: 3勝クラス（旧1600万）
  5: OP / Listed
  6: G3 / GIII
  7: G2 / GII
  8: G1 / GI

レース格スコア（NAR）:
  1: C3/C
  2: C2
  3: C1
  4: B3/B
  5: B2
  6: B1
  7: A3/A
  8: A2
  9: A1
  10: 重賞（S1/S2等）

使い方:
  .venv/bin/python3 functions/scrape/parse_race_grade.py
"""

import re
import os
import json
import glob
from collections import Counter

HTML_DIR = os.path.join(os.path.dirname(__file__), "raceRawHtmlData")
OUT_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "data", "race_grades.json")


# ---------------------------------------------------------------------------
# JRA グレード判定
# ---------------------------------------------------------------------------
def classify_jra(h1_text: str) -> int:
    t = h1_text

    # 括弧内グレード（優先度高）
    if re.search(r'\(GI\)|\(G1\)', t):   return 8
    if re.search(r'\(GII\)|\(G2\)', t):  return 7
    if re.search(r'\(GIII\)|\(G3\)', t): return 6
    if re.search(r'\([JG]?L\)',    t):    return 5  # Listed
    if re.search(r'\(OP\)',        t):    return 5
    if re.search(r'\(3勝\)',       t):    return 4
    if re.search(r'\(2勝\)',       t):    return 3
    if re.search(r'\(1勝\)',       t):    return 2

    # h1 全体テキストに含まれるクラス名
    if '新馬' in t:    return 0
    if '未勝利' in t:  return 1
    if '3勝クラス' in t or '1600万' in t: return 4
    if '2勝クラス' in t or '1000万' in t: return 3
    if '1勝クラス' in t or '500万' in t:  return 2
    if 'オープン' in t: return 5

    # 重賞名（括弧なし）→ OP 扱い
    return 5


# ---------------------------------------------------------------------------
# NAR グレード判定
# ---------------------------------------------------------------------------
NAR_GRADE_MAP = {
    'S1': 11, 'S2': 10,
    'A1': 9, 'A2': 8, 'A3': 7, 'A': 7,
    'B1': 6, 'B2': 5, 'B3': 4, 'B': 4,
    'C1': 3, 'C2': 2, 'C3': 1, 'C4': 0, 'C': 1,
}

def classify_nar(h1_text: str) -> int:
    # 括弧内グレード: (A1), (B), (C3) など
    m = re.search(r'\(([SABCsabc]\d?)\)', h1_text)
    if m:
        key = m.group(1).upper()
        return NAR_GRADE_MAP.get(key, 5)

    # 重賞表記（GI/GII/GIII など NAR重賞）
    if re.search(r'\(GI\)|\(G1\)', h1_text):   return 8
    if re.search(r'\(GII\)|\(G2\)', h1_text):  return 7
    if re.search(r'\(GIII\)|\(G3\)', h1_text): return 6

    # h1 全体がクラス名のパターン（例: "C1", "C3一", "B2", "A一", "C4ー3", "C2四組", "B4組"）
    m2 = re.match(r'^(?:\d+歳以上)?([SABCsabc]\d?)(?:[一二三四五六七八九十ー\-\d組]|$)', h1_text.strip())
    if m2:
        key = m2.group(1).upper()
        grade = NAR_GRADE_MAP.get(key)
        if grade is None:
            # C9, B4 など標準外の番号 → 基本クラス（最初の文字）で判定
            grade = NAR_GRADE_MAP.get(key[0], 5)
        return grade

    if '未勝利' in h1_text: return 1
    if '新馬'   in h1_text: return 0
    # "2歳N組" などの2歳レース → 新馬相当
    if re.match(r'^\d+歳', h1_text.strip()): return 0
    return 5  # 不明 → OP相当


# ---------------------------------------------------------------------------
# venue_code から JRA / NAR を判定
# ---------------------------------------------------------------------------
def is_jra(race_id: str) -> bool:
    venue = int(race_id[4:6])
    return venue <= 10


# ---------------------------------------------------------------------------
# メイン
# ---------------------------------------------------------------------------
def main():
    html_files = sorted(glob.glob(os.path.join(HTML_DIR, "*.html")))
    print(f"HTML files: {len(html_files):,}")

    grades: dict[str, int] = {}
    unknown_counter = Counter()
    errors = 0

    for i, path in enumerate(html_files):
        if i % 10000 == 0:
            print(f"  {i:,}/{len(html_files):,} ...", flush=True)

        race_id = os.path.basename(path).replace(".html", "")

        try:
            with open(path, encoding="utf-8", errors="ignore") as fh:
                content = fh.read()
        except Exception:
            errors += 1
            continue

        h1_m = re.search(r"<h1>([^<]+)", content)
        h1_text = h1_m.group(1).strip() if h1_m else ""

        if is_jra(race_id):
            grade = classify_jra(h1_text)
        else:
            grade = classify_nar(h1_text)

        grades[race_id] = grade

        # 不明パターン収集（デバッグ用）
        if grade == 5 and not any(k in h1_text for k in ['オープン', 'OP', '特別', 'ステーク', 'カップ', '賞', '記念']):
            unknown_counter[h1_text[:40]] += 1

    print(f"\n完了: {len(grades):,} レース, エラー: {errors}")

    # 分布確認
    dist = Counter(grades.values())
    label = {0:'新馬', 1:'未勝利', 2:'1勝', 3:'2勝', 4:'3勝', 5:'OP/特別',
             6:'G3', 7:'G2', 8:'G1', 9:'NAR-A1', 10:'NAR-S2', 11:'NAR-S1'}
    print("\n=== グレード分布 ===")
    for k in sorted(dist.keys()):
        print(f"  {k} ({label.get(k, '?')}): {dist[k]:,}")

    if unknown_counter:
        print(f"\n不明パターン（上位10）:")
        for k, v in unknown_counter.most_common(10):
            print(f"  {v:3d} '{k}'")

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as fh:
        json.dump(grades, fh, ensure_ascii=False)
    print(f"\n保存: {OUT_PATH}")


if __name__ == "__main__":
    main()
