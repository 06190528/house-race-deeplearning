"""
netkeiba 馬ページ(horse) の生HTML → 馬プロフィールJSON(段階2: 段階1で保存した生HTMLから抽出)

入力: functions/scrape/netkeibaHorseRawHtmlData/horse/<horse_id>.html (+ _manifest.jsonl)
出力: data/netkeiba_horse_profile.json
  { horse_id: {birth_date(ISO), birth_year, trainer_id, trainer_name, trainer_region,
               owner_id, owner_name, breeder_id, breeder_name, production_area,
               sale_price_raw, sale_price_man(万円, 無ければnull), relative_horse_ids, fetched_at} }

使い方(再実行で、増えた分も取り込む。毎回全件を再パースして出力を作り直す):
  python3 functions/scrape/parse_netkeiba_horse.py            # 出力 + 欠損率を表示
  python3 functions/scrape/parse_netkeiba_horse.py --stats-only  # 書き出さず欠損率だけ

リーク対策(意図的に出力しない): 獲得賞金・通算成績・主な勝鞍は「取得時点の累積成績」で、
  レース時点の値ではないため含めない(必要なら結果データから日付で切って作り直す)。
注意:
  - 生年月日・産地・生産者・セリ価格は馬に固定(リークなし)。
  - 調教師・馬主は取得時点の所属。移籍で変わり得るので、レース時点の所属には使わない
    (レース時点の調教師所属は結果HTMLの調教師列の [東]/[西]/[地] を使う)。
  - 近親馬は血縁のIDだけ(その成績は含めない)。
"""
import argparse
import html as htmlmod
import json
import re
from pathlib import Path

HERE = Path(__file__).parent
RAW = HERE / "netkeibaHorseRawHtmlData"
OUT = HERE.parent.parent / "data" / "netkeiba_horse_profile.json"


def _text(s: str) -> str:
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", htmlmod.unescape(s)).strip()


def _first_link(td: str):
    m = re.search(r'<a href="https?://db\.netkeiba\.com/(trainer|owner|breeder)/(\w+)/"[^>]*>(.*?)</a>', td, re.S)
    if not m:
        return None, None
    return m.group(2), _text(m.group(3))


def parse_profile(html: str) -> dict:
    m = re.search(r'<table[^>]*db_prof_table.*?</table>', html, re.S)
    rows = {}
    if m:
        for th, td in re.findall(r'<tr>\s*<th>(.*?)</th>\s*<td>(.*?)</td>\s*</tr>', m.group(0), re.S):
            rows[_text(th)] = td
    out = {k: None for k in [
        "birth_date", "trainer_id", "trainer_name", "trainer_region", "owner_id", "owner_name",
        "breeder_id", "breeder_name", "production_area", "sale_price_raw", "sale_price_man",
        "relative_horse_ids", "birth_year"]}
    if "生年月日" in rows:
        t = _text(rows["生年月日"])
        d = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", t)
        out["birth_date"] = f"{d.group(1)}-{int(d.group(2)):02d}-{int(d.group(3)):02d}" if d else None
        out["birth_year"] = int(d.group(1)) if d else None
    if "調教師" in rows:
        tid, tname = _first_link(rows["調教師"])
        out["trainer_id"], out["trainer_name"] = tid, tname
        r = re.search(r"\((東|西|地|美浦|栗東|南関東|[^)]{1,6})\)\s*$", _text(rows["調教師"]))
        out["trainer_region"] = r.group(1) if r else None
    if "馬主" in rows:
        oid, oname = _first_link(rows["馬主"])
        out["owner_id"], out["owner_name"] = oid, oname
    if "生産者" in rows:
        bid, bname = _first_link(rows["生産者"])
        out["breeder_id"], out["breeder_name"] = bid, bname
    if "産地" in rows:
        out["production_area"] = _text(rows["産地"]) or None
    if "セリ取引価格" in rows:
        t = _text(rows["セリ取引価格"])
        out["sale_price_raw"] = t if t and t != "-" else None
        v = re.search(r"([\d,]+)万円", t)
        out["sale_price_man"] = int(v.group(1).replace(",", "")) if v else None
    if "近親馬" in rows:
        out["relative_horse_ids"] = re.findall(r'db\.netkeiba\.com/horse/(\w+)/', rows["近親馬"])
    return out


def load_manifest(kind: str) -> dict:
    p = RAW / kind / "_manifest.jsonl"
    m = {}
    if p.exists():
        for line in open(p, encoding="utf-8"):
            r = json.loads(line)
            if r.get("status") == 200:
                m[r["id"]] = r.get("fetched_at")
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", default="horse")
    ap.add_argument("--stats-only", action="store_true")
    a = ap.parse_args()
    fetched = load_manifest(a.kind)
    result, noprof = {}, []
    for p in sorted((RAW / a.kind).glob("*.html")):
        hid = p.stem
        prof = parse_profile(p.read_text(encoding="utf-8", errors="replace"))
        if prof["birth_date"] is None and prof["trainer_id"] is None and prof["breeder_id"] is None:
            noprof.append(hid)  # プロフィール表が取れない(壊れたHTML等)
            continue
        prof["fetched_at"] = fetched.get(hid)
        result[hid] = prof
    n = len(result)
    print(f"{n} 件パース / プロフィール取得不可 {len(noprof)} 件 {noprof[:5]}")
    for k in ["birth_date", "trainer_id", "trainer_region", "owner_id", "breeder_id", "production_area",
              "sale_price_man", "fetched_at"]:
        miss = sum(1 for v in result.values() if v[k] is None)
        print(f"  欠損 {k:16s} {miss:5d} ({miss / max(n, 1):.1%})")
    rel0 = sum(1 for v in result.values() if not v["relative_horse_ids"])
    print(f"  近親馬なし        {rel0:5d} ({rel0 / max(n, 1):.1%})")
    if a.stats_only:
        return
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(OUT)
    print(f"-> {OUT}")


if __name__ == "__main__":
    main()
