"""足りない開催日の keibaodds 時系列オッズ(NAR)を、2並列で取り切るまで繰り返す。Windowsの常駐用(pythonwで動く)。

使い方(functions/scrape で): python fetch_keibaodds_gap.py <日付ファイル(1行1日 YYYY-MM-DD)>
出力: keibaoddsRawJsonData_nar/<日付>.json、データの無い日は _nodata.txt。ログ logs/keibaodds_gap{0,1}.out と logs/keibaodds_gap.log(残り日数)
停止: keibaoddsRawJsonData_nar/STOP_SCRAPE を作る(次の周で終わる)。残りが減らない周は待ちを倍にする(10分→最大6時間)。並列は2まで(増やすとタイムアウトが出た)。
"""
import os, subprocess, sys, time
from datetime import datetime
from pathlib import Path

H = Path(__file__).resolve().parent
O = H / "keibaoddsRawJsonData_nar"; O.mkdir(exist_ok=True); (H / "logs").mkdir(exist_ok=True)
want = set(Path(sys.argv[1]).read_text(encoding="utf-8").split())
todo_f = H / "logs" / "keibaodds_gap_todo.txt"


def left():
    nd = O / "_nodata.txt"
    skip = set(nd.read_text(encoding="utf-8").split()) if nd.exists() else set()
    return sorted(d for d in want - skip if not (O / f"{d}.json").exists())


def log(m):
    with open(H / "logs" / "keibaodds_gap.log", "a", encoding="utf-8") as f:
        f.write(f"{datetime.now():%m-%d %H:%M:%S} {m}\n")


wait = 600
while (t := left()) and not (O / "STOP_SCRAPE").exists():
    log(f"開始 残り {len(t)}日")
    todo_f.write_text("\n".join(t), encoding="utf-8")
    env = {**os.environ, "DATES_FILE": str(todo_f), "PYTHONUTF8": "1"}
    ps = [subprocess.Popen([sys.executable.replace("pythonw", "python"), "-u", "fetch_keibaodds_nar.py", str(k), "2"], cwd=H, env=env,
                           stdout=open(H / "logs" / f"keibaodds_gap{k}.out", "a", encoding="utf-8"), stderr=subprocess.STDOUT,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) for k in (0, 1)]
    for p in ps: p.wait()
    n = len(left())
    if not n: break
    wait = 600 if n < len(t) else min(wait * 2, 6 * 3600)
    log(f"終了 残り {n}日。{wait // 60}分後に再実行"); time.sleep(wait)
log(f"完了または停止 残り {len(left())}日")
