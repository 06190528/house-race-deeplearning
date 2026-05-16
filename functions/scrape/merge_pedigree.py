"""
血統データマージスクリプト

keibalab/pedigree.json + netkeiba/pedigree_netkeiba.json を統合し、
functions/scrape/pedigree.json を生成する。

マージ優先度: keibalab > netkeiba
  - keibalab は bloodline_family / sire_bloodline 等の系統情報を持つため優先
  - netkeiba は keibalab にないhorse_idを補完する

使い方:
  python functions/scrape/merge_pedigree.py
  python functions/scrape/merge_pedigree.py --report
"""

import json
import argparse
from pathlib import Path

_HERE            = Path(__file__).parent
KEIBALAB_JSON    = _HERE / "keibalab" / "pedigree.json"
NETKEIBA_JSON    = _HERE / "netkeiba" / "pedigree_netkeiba.json"
OUTPUT_JSON      = _HERE / "pedigree.json"


def load(path: Path) -> dict:
    if not path.exists():
        return {}
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def main(report: bool = False):
    print("読み込み中...")
    keibalab = load(KEIBALAB_JSON)
    netkeiba  = load(NETKEIBA_JSON)

    print(f"  keibalab : {len(keibalab):,} 件")
    print(f"  netkeiba : {len(netkeiba):,} 件")

    # netkeiba を先に展開し keibalab で上書き（keibalab 優先）
    merged: dict = {}
    merged.update(netkeiba)
    merged.update(keibalab)

    # 空レコード（404 等）は除外
    merged = {k: v for k, v in merged.items() if v}

    print(f"  統合後  : {len(merged):,} 件（空レコード除外済み）")

    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(merged, f, ensure_ascii=False, indent=2)

    print(f"出力: {OUTPUT_JSON}")

    if report:
        only_keibalab = set(keibalab) - set(netkeiba)
        only_netkeiba  = set(netkeiba) - set(keibalab)
        both           = set(keibalab) & set(netkeiba)
        print(f"\n  keibalab のみ : {len(only_keibalab):,}")
        print(f"  netkeiba のみ : {len(only_netkeiba):,}")
        print(f"  両方あり      : {len(both):,}")

        # sire_id カバレッジ
        sire_count = sum(1 for v in merged.values() if v.get("sire_id"))
        print(f"\n  sire_id あり  : {sire_count:,} / {len(merged):,} ({sire_count/len(merged)*100:.1f}%)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="血統データマージスクリプト")
    parser.add_argument("--report", action="store_true", help="ソース別統計を表示")
    args = parser.parse_args()
    main(report=args.report)
