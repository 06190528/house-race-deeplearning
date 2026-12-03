"""
netkeiba 5代血統ページの生HTML → 構造化JSON (段階2: パースのみ。ネットワークアクセスなし)

入力 : functions/scrape/netkeibaHorseRawHtmlData/ped/<horse_id>.html (fetch_netkeiba_horse.py --kind ped で取得)
出力 : data/netkeiba_ped.json  {horse_id: {"name":..., "anc": {"S":{id,name,country,year,color,line,fam,cross}, "D":..., "SS":..., ...}}}
        anc のキーは祖先の経路。S=父, D=母, SS=父父, SD=父母, DS=母父, DD=母母, SSS... 5代まで(62頭)。
        fam = 牝系番号(例 "8-c")。cross = 赤字(複数回出る祖先=クロス)なら true。
        line = 系統名(子の世代1〜2代に付くことが多い。無ければ null)。
使い方:
  python3 functions/scrape/parse_netkeiba_ped.py            # 全件パースして data/netkeiba_ped.json を新規作成
  python3 functions/scrape/parse_netkeiba_ped.py --check    # 欠損・件数の要約のみ表示(書き込まない)
欠損: 祖先セルが62個に満たない場合は n_anc<62 を記録(取得失敗/血統不明)。
"""
import argparse
import json
import re
import sys
from itertools import product
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RAW = ROOT / "netkeibaHorseRawHtmlData" / "ped"
OUT = ROOT.parent.parent / "data" / "netkeiba_ped.json"


def preorder_paths(depth=5, prefix=""):
    """完全二叉木のpre-order(父→母)。表のtd出現順と一致。"""
    if len(prefix) == depth:
        return [prefix]
    out = [prefix] if prefix else []
    if len(prefix) < depth:
        out += preorder_paths(depth, prefix + "S")
        out += preorder_paths(depth, prefix + "D")
    return out


def _paths():
    res = []
    def rec(p):
        if p:
            res.append(p)
        if len(p) < 5:
            rec(p + "S")
            rec(p + "D")
    rec("")
    return res


PATHS = _paths()  # 62個
GEN_BY_ROWSPAN = {16: 1, 8: 2, 4: 3, 2: 4}


def parse_html(html: str):
    m = re.search(r'<table[^>]*class="blood_table[^"]*"[^>]*>(.*?)</table>', html, re.S)
    if not m:
        return None
    tbl = m.group(1)
    cells = re.findall(r"<td\b([^>]*)>(.*?)</td>", tbl, re.S)
    anc = {}
    for (attrs, body), path in zip(cells, PATHS):
        rs = re.search(r'rowspan="(\d+)"', attrs)
        gen = GEN_BY_ROWSPAN.get(int(rs.group(1)), 5) if rs else 5
        if gen != len(path):  # 構造のずれ
            return {"error": f"gen_mismatch at {path}"}
        a = re.search(r'<a href="https://db\.netkeiba\.com/horse/([0-9a-zA-Z]+)/">(.*?)</a>', body, re.S)
        if not a:
            anc[path] = None
            continue
        hid, inner = a.group(1), a.group(2)
        cross = 'class="red"' in inner
        name = re.sub(r"<[^>]+>", "", inner).replace("&nbsp;", " ").strip()
        country = None
        mc = re.search(r"\s*\(([^)]+)\)\s*$", name)
        if mc:
            country = mc.group(1)
            name = name[: mc.start()].strip()
        rest = body[a.end():]
        ym = re.search(r"<br\s*/?>\s*(\d{4})\s*([^\s<]*)", rest)
        year = int(ym.group(1)) if ym else None
        color = ym.group(2) if ym and ym.group(2) else None
        # 系統名: [血統][産駒] の行の次の <br /> テキスト
        lm = re.search(r"産駒</a>\]\s*<br\s*/?>\s*([^<\n]+)", rest)
        line = lm.group(1).strip() if lm else None
        fm = re.search(r"<div>\s*([0-9]+(?:-[a-z]+)?)\s*</div>", rest)
        fam = fm.group(1) if fm else None
        anc[path] = {"id": hid, "name": name, "country": country, "year": year,
                     "color": color, "line": line, "fam": fam, "cross": cross}
    return {"n_anc": sum(v is not None for v in anc.values()), "anc": anc}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    a = ap.parse_args()
    res, bad = {}, []
    for f in sorted(RAW.glob("*.html")):
        r = parse_html(f.read_text(encoding="utf-8", errors="replace"))
        if r is None or "error" in r:
            bad.append((f.stem, r))
            continue
        res[f.stem] = r
    n62 = sum(v["n_anc"] == 62 for v in res.values())
    print(f"files={len(res)+len(bad)} parsed={len(res)} bad={len(bad)} n_anc==62:{n62}")
    for b in bad[:5]:
        print("BAD", b)
    if not a.check:
        OUT.parent.mkdir(exist_ok=True)
        OUT.write_text(json.dumps(res, ensure_ascii=False), encoding="utf-8")
        print("wrote", OUT)


if __name__ == "__main__":
    main()
