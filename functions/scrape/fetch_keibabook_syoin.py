#!/usr/bin/env python3
"""
競馬ブックの「前走インタビュー」ページ(/cyuou/syoin/<id>)を、JRAの過去レースぶん取得する(Stage1: クリーンHTML保存)。
中身: 出走全頭の「前走インタビュー(騎手の談話)」と「次走へのメモ(記者のメモ)」。無料・ログイン不要。2016年まで遡れることを確認済み(2026-12-06)。
※調教ページ(/cyuou/cyokyo)は過去レースでは表が空(会員限定)のため対象外。
IDの変換: netkeiba の race_id(年4+場2+回2+日2+R2) → 競馬ブック(年4+回2+場2+日2+R2)。場コードは 京都00 阪神01 中京02 小倉03 東京04 中山05 福島06 新潟07 札幌08 函館09。
使い方: .venv/bin/python3 functions/scrape/fetch_keibabook_syoin.py --from 20250101 --to 20251231 [--interval 4] [--max 50]
保存: functions/scrape/keibabookSyoinRawHtml/<netkeiba_race_id>.html と index.jsonl(状態)。既存はスキップ=再開可能。新しい日付から順に取る。
安全: 1ワーカー・既定4秒間隔(+ゆらぎ)。403/429は即停止。302(ページ無し)は記録して続行。5xx/通信エラーが3連続で10分待ち、3回続けば停止。
"""
import argparse, http.client, json, os, random, re, sys, time, urllib.parse
HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raceRawHtmlData"); OUT = os.path.join(HERE, "keibabookSyoinRawHtml")
DATES = os.path.join(HERE, "..", "..", "data", "race_dates.json")
KB = {"01": "08", "02": "09", "03": "06", "04": "07", "05": "04", "06": "05", "07": "02", "08": "00", "09": "01", "10": "03"}
ap = argparse.ArgumentParser()
ap.add_argument("--from", dest="d0", default="20250101"); ap.add_argument("--to", dest="d1", default="20251231")
ap.add_argument("--interval", type=float, default=4.0); ap.add_argument("--max", type=int, default=0)
a = ap.parse_args()
os.makedirs(OUT, exist_ok=True)
dates = json.load(open(DATES))
ids = sorted((i for i in dates if i[4:6] in KB and a.d0 <= dates[i] <= a.d1), key=lambda i: dates[i], reverse=True)
def kb_id(i): return i[:4] + i[6:8] + KB[i[4:6]] + i[8:10] + i[10:12]
class Clean:  # script/style を除いて保存
    RE = re.compile(r"<(script|style)\b.*?</\1>", re.S | re.I)
def fetch(path):
    c = http.client.HTTPSConnection("p.keibabook.co.jp", timeout=30)
    try:
        c.request("GET", path, headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", "Accept-Language": "ja"})
        r = c.getresponse(); body = r.read()
        return r.status, body.decode("utf-8", "replace")
    except Exception as e:
        return 0, str(e)
    finally:
        c.close()
todo = [i for i in ids if not os.path.exists(os.path.join(OUT, i + ".html")) and i not in set()]
print(f"対象 {len(ids)} レース({a.d0}〜{a.d1}) / 未取得 {len(todo)}", flush=True)
idx = open(os.path.join(OUT, "index.jsonl"), "a", encoding="utf-8")
bad, done = 0, 0
for i in todo:
    if a.max and done >= a.max: break
    for k in range(4):
        st, body = fetch(f"/cyuou/syoin/{kb_id(i)}")
        if st in (403, 429): print("停止:", st, i, flush=True); sys.exit(2)
        if st == 200 or st == 302: bad = 0; break
        bad += 1
        if bad >= 3:
            if k == 3: print("停止: 5xx/通信エラーが続く", st, flush=True); sys.exit(3)
            print(f"  {st} が続く。10分待つ", flush=True); time.sleep(600); bad = 0
    rec = {"id": i, "kb_id": kb_id(i), "date": dates[i], "status": st}
    if st == 200:
        html = Clean.RE.sub("", body); rec["bytes"] = len(html)
        tmp = os.path.join(OUT, i + ".html.tmp"); open(tmp, "w", encoding="utf-8").write(html); os.replace(tmp, os.path.join(OUT, i + ".html"))
    idx.write(json.dumps(rec, ensure_ascii=False) + "\n"); idx.flush(); done += 1
    if done % 100 == 0: print(f"[{done}/{len(todo)}] {dates[i]} {i} ({st})", flush=True)
    time.sleep(a.interval * random.uniform(0.9, 1.3))
print("完了", done, flush=True)
