"""オッズパークのAI予想(出走表+4モデルの印+自信度)の、その時点のページを保存する(発走前の印が、レース後の表示と同じかを調べるための前向きスナップショット)。
使い方(functions/scrape で): python3 snapshot_os_ai.py [--date YYYYMMDD]   (日付の既定は今日。日本時間)
動作: RaceList.do?race_date=<日付> から、その日の競馬場(ばんえい03を除く)を読み、各場のページを保存する。
保存: racePagesRawHtml/os_ai_snap/<日付>_<場>_<HHMM>.html (HHMMは取得時刻)。同じ日を、朝・昼・夜の複数回取って、後のページと比べる。
比べ方: parse_oddspark_ai.parse_page で、(日付,場,レース,馬番)ごとの mk_*/conf_* を、スナップショットの時刻ごとに突き合わせる。
間隔3秒・直列(1回の実行で十数ページ)。403/429/400で停止。
"""
import argparse
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from fetch_oddspark_ai import UA, URL, fetch  # noqa: E402
from adaptive_rate import AdaptiveRate  # noqa: E402

D = Path(__file__).parent / "racePagesRawHtml" / "os_ai_snap"
JST = timezone(timedelta(hours=9))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=datetime.now(JST).strftime("%Y%m%d"))
    a = ap.parse_args()
    D.mkdir(parents=True, exist_ok=True)
    rate = AdaptiveRate(D / "rate.json", start=3.0, floor=2.0)
    hhmm = datetime.now(JST).strftime("%H%M")
    st, html = fetch(URL.format(d=a.date), rate)
    if st != 200 or not html:
        sys.exit(f"取得失敗 status={st}")
    jos = list(dict.fromkeys(re.findall(r'class="jo-link[^"]*"\s+href="\?jo_code=(\d+)&(?:amp;)?race_date=' + a.date, html)))
    sel = re.search(r'jo-link\s+selected[^"]*"\s+href="\?jo_code=(\d+)', html)
    pages = {sel.group(1): html} if sel else {}
    for jo in jos:
        if jo in pages or jo == "03":
            continue
        s2, h2 = fetch(f"https://www.oddspark.com/keiba/yosou/ai/RaceList.do?jo_code={jo}&race_date={a.date}", rate)
        if s2 == 200 and h2:
            pages[jo] = h2
    for jo, h in pages.items():
        if jo == "03":
            continue
        (D / f"{a.date}_{jo}_{hhmm}.html").write_text(h, encoding="utf-8")
    print(f"{a.date} {hhmm} 保存 {sorted(k for k in pages if k != '03')}", flush=True)


if __name__ == "__main__":
    main()
