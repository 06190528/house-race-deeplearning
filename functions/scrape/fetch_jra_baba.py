"""
JRA公式「クッション値・含水率一覧」PDFの取得(Stage1: 生PDF保存)
取得元: https://www.jra.go.jp/keiba/baba/archive/<年>.html → <年>pdf/<場><開催回>.pdf (2019〜2026、年約36件)
内容: 開催日ごとの 芝クッション値・含水率(芝/ダ、ゴール前/4コーナー)・使用コース(A〜D)・測定時刻(朝=発走前に使える)
保存先: functions/scrape/jraBabaPdf/<年>_<場><回>.pdf  (既存はスキップ。再開可能)
使い方: python3 fetch_jra_baba.py [開始年 終了年]   逐次・2秒間隔。403/429/503で即停止。
パース: parse_jra_baba.py
"""
import os, re, sys, time, requests
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)"}
OUT = os.path.join(os.path.dirname(__file__), "jraBabaPdf"); os.makedirs(OUT, exist_ok=True)
y0, y1 = (int(sys.argv[1]), int(sys.argv[2])) if len(sys.argv) == 3 else (2019, 2026)
def get(u):
    r = requests.get(u, headers=UA, timeout=30)
    if r.status_code in (403, 429, 503): print("停止:", r.status_code, u); sys.exit(1)
    return r
n = 0
for y in range(y0, y1 + 1):
    page = get(f"https://www.jra.go.jp/keiba/baba/archive/{y}.html").text; time.sleep(2)
    for name in sorted(set(re.findall(rf"archive/{y}pdf/([a-z]+\d+)\.pdf", page))):
        p = os.path.join(OUT, f"{y}_{name}.pdf")
        if os.path.exists(p): continue
        r = get(f"https://www.jra.go.jp/keiba/baba/archive/{y}pdf/{name}.pdf")
        if r.status_code == 200 and r.content[:4] == b"%PDF":
            open(p, "wb").write(r.content); n += 1
        else: print("失敗", y, name, r.status_code)
        time.sleep(2)
    print(y, "完了 累計保存", n, flush=True)
