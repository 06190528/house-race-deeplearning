"""
netkeiba 追い切り評価ページ(oikiriEvalRawHtmlData/*.html)をパースして data/oikiri_eval.pkl / .csv に出力(段階2)

1行 = 1出走馬: race_id, umaban, waku, horse_id, horse_name, comment(調教の短評), grade(A/B/C等), cancelled, fetched_at, venue, year
結合キー: race_id(12桁) + umaban、または horse_id。
被覆率も表示する(--coverage: raceRawHtmlData系の出走馬数に対する付与率はここでは出さず、race_id数と頭数を表示)。

使い方:
  python3 functions/scrape/parse_oikiri_eval.py                       # 全件 → data/oikiri_eval.pkl, data/oikiri_eval.csv
  python3 functions/scrape/parse_oikiri_eval.py --dir <生HTMLのdir> --out <出力パス(拡張子なし)>
  .<時刻>.html(--live の再取得)も読み、snapshot 列に取得時刻を入れる(race_id ごと複数行になり得る)
注意: 生HTMLは取得時刻(fetched_at)以降の評価。レース前に確定した内容かは memos/prereg_cyokyo_eval.md を参照。
"""
import argparse
import json
import re
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).parent
ROOT = HERE.parent.parent


def parse_file(path: Path):
    h = path.read_text(encoding="utf-8", errors="replace")
    m = re.match(r"(\d{12})(?:\.(\d{12}))?\.html$", path.name)
    rid, snap = m.group(1), m.group(2)
    rows = re.findall(r'<tr[^>]*HorseList[^>]*>(.*?)</tr>', h, re.S)
    out = []
    for r in rows:
        um = re.search(r'class="Umaban"[^>]*>\s*(\d+)', r)
        if not um:
            continue
        waku = re.search(r'class="Waku\d"[^>]*>\s*<span>(\d+)', r)
        hid = re.search(r'/horse/(\d+)', r)
        name = re.search(r'class="Horse_Name"><a[^>]*>([^<]*)</a>', r)
        crit = re.search(r'class="Training_Critic"[^>]*>(.*?)</td>', r, re.S)
        rank = re.search(r'<td[^>]*class="Rank_[^"]*"[^>]*>\s*([^<\s]*)\s*</td>', r)
        cancelled = "取消" in re.sub(r"<[^>]+>", "", r)   # 取消馬も短評・評価が残る行がある。取消は出馬表側の結果でも確認すること
        out.append({
            "race_id": rid, "snapshot": snap, "umaban": int(um.group(1)),
            "waku": int(waku.group(1)) if waku else None,
            "horse_id": hid.group(1) if hid else None,
            "horse_name": name.group(1).strip() if name else None,
            "comment": re.sub(r"<[^>]+>", "", crit.group(1)).strip() if crit else None,
            "grade": rank.group(1) if rank else None,
            "cancelled": bool(cancelled),
        })
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default=str(HERE / "oikiriEvalRawHtmlData"))
    ap.add_argument("--out", default=str(ROOT / "data" / "oikiri_eval"))
    a = ap.parse_args()
    d = Path(a.dir)
    fetched = {}
    mf = d / "_manifest.jsonl"
    if mf.exists():
        for l in open(mf, encoding="utf-8"):
            j = json.loads(l)
            if j.get("result") == "saved":
                fetched[j.get("file", j["race_id"] + ".html")] = j["fetched_at"]
    rows = []
    files = sorted(p for p in d.glob("*.html") if re.match(r"\d{12}(\.\d{12})?\.html$", p.name))
    for p in files:
        for r in parse_file(p):
            r["fetched_at"] = fetched.get(p.name)
            rows.append(r)
    df = pd.DataFrame(rows)
    if df.empty:
        print("0行")
        return 1
    df["venue"] = df.race_id.str[4:6]
    df["year"] = df.race_id.str[:4].astype(int)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    df.to_pickle(a.out + ".pkl")
    df.to_csv(a.out + ".csv", index=False, encoding="utf-8")
    print(f"files={len(files)} races={df.race_id.nunique()} rows={len(df)} → {a.out}.pkl/.csv")
    print("grade分布:", df.grade.value_counts(dropna=False).to_dict())
    print("comment空:", int(df.comment.isna().sum()), "取消:", int(df.cancelled.sum()))
    print("comment種類数:", df.comment.nunique())
    return 0


if __name__ == "__main__":
    sys.exit(main())
