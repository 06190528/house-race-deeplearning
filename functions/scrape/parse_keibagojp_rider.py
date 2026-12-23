"""地方競馬公式の成績表(段階1の保存済みHTML)から、騎手の減量記号・所属を抜き出す(段階2)。Windowsで回す。

使い方(プロジェクト直下): python functions/scrape/parse_keibagojp_rider.py [--from 2017] [--workers 4]
入力: functions/scrape/keibaGoJpRawHtmlData/ の RaceMarkTable__*.html(ばんえい・対応表に無い場は除く)
出力: data/keibagojp_rider.csv.gz  列 race_id(netkeiba形式), horse_number, horse_name, rider, mark, kg, rider_aff, horse_aff
  着順・タイム・人気は、結果なので抜き出さない。
"""
import argparse, html, os, re
from concurrent.futures import ProcessPoolExecutor
import pandas as pd

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
D = os.path.join(ROOT, "functions/scrape/keibaGoJpRawHtmlData")
VENUE = {36: 30, 10: 35, 11: 36, 18: 42, 19: 43, 20: 44, 21: 45, 22: 46, 23: 47, 24: 48, 27: 50, 28: 51, 31: 54, 32: 55}   # 公式の場コード → netkeiba
KG = {"★": 4, "▲": 3, "△": 2, "◇": 2, "☆": 1}
FN = re.compile(r"RaceMarkTable__k_raceDate=(\d{4})_2F(\d\d)_2F(\d\d)__k_raceNo=(\d+)__k_babaCode=(\d+)\.html$")
txt = lambda s: re.sub(r"[\s\u3000]+", "", html.unescape(re.sub(r"<[^>]+>", "", s)))


def one(p):
    y, m, d, r, b = FN.search(p).groups(); h = open(p, encoding="utf-8", errors="ignore").read(); out = []
    rid = f"{y}{VENUE[int(b)]:02d}{m}{d}{int(r):02d}"
    for tr in re.findall(r'<tr class="tBorder">(.*?)</tr>', h, re.S):
        c = {k: v for k, v in re.findall(r'<td class="([a-p])\b[^"]*"[^>]*>(.*?)</td>', tr, re.S)}
        if not {"c", "d", "h"} <= set(c) or not txt(c["c"]).isdigit(): continue
        sp = re.search(r"<span>(.*?)</span>", c["h"], re.S); aff = txt(sp.group(1)).strip("（）()") if sp else ""
        nm = txt(re.sub(r"<span>.*?</span>", "", c["h"], flags=re.S)); mk = nm[:1] if nm[:1] in KG else ""
        out.append((rid, int(txt(c["c"])), txt(c["d"]), nm[len(mk):], mk, KG.get(mk, 0), aff, txt(c.get("e", ""))))
    return out


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--from", dest="y0", type=int, default=2017); ap.add_argument("--workers", type=int, default=4); a = ap.parse_args()
    fs = []
    for sub in ("pages/KeibaWeb/TodayRaceInfo", "KeibaWeb/TodayRaceInfo"):
        q = os.path.join(D, sub)
        if os.path.isdir(q):
            for f in os.scandir(q):
                m = FN.search(f.name)
                if m and int(m[1]) >= a.y0 and int(m[5]) in VENUE: fs.append(f.path)
    print("ページ", len(fs), flush=True); rows = []
    with ProcessPoolExecutor(a.workers) as ex:
        for i, r in enumerate(ex.map(one, fs, chunksize=200)):
            rows += r
            if i % 20000 == 0: print(i, len(rows), flush=True)
    o = pd.DataFrame(rows, columns=["race_id", "horse_number", "horse_name", "rider", "mark", "kg", "rider_aff", "horse_aff"])
    n = len(o); o = o.drop_duplicates(["race_id", "horse_number"]); p = os.path.join(ROOT, "data/keibagojp_rider.csv.gz"); o.to_csv(p + ".tmp.gz", index=False); os.replace(p + ".tmp.gz", p)
    print("行", n, "重複を除いて", len(o), "レース", o.race_id.nunique(), "記号", o["mark"].value_counts().to_dict())


if __name__ == "__main__":
    main()
