"""クローラを「止まったら待って再実行」し続ける薄いループ(常時起動のWindows用。Macでも動く)。
使い方(functions/scrape で):
  pythonw crawl_loop.py --name yahoo --data yahooKeibaRawHtmlData -- crawl_yahoo_keiba.py --workers 1 --interval 1.5
  pythonw crawl_loop.py --name keibabook --data keibabookRawHtmlData -- crawl_keibabook.py --workers 1 --delay 3
動作:
  - `--` 以降のコマンド(python <script> <args>)を実行し、ログを logs/<name>_loop.log に追記
  - 終了したら、未取得キュー(<data>/state.json の queue)が空なら完了して終了。STOP_SCRAPE があれば終了
  - 10分以上動いてから終了した場合(通常の停止・回線切断など)は5分後に再実行。すぐ終了する場合(ブロックの疑い)は、待ちを倍にしていく(5分→10→20…最大6時間)
  - 止める: <data>/STOP_SCRAPE を作る(再開は削除してからタスクを起動)
"""
import argparse, json, os, subprocess, sys, time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
ap = argparse.ArgumentParser()
ap.add_argument("--name", required=True)
ap.add_argument("--data", required=True)
ap.add_argument("cmd", nargs=argparse.REMAINDER)
a = ap.parse_args()
cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd
DATA = HERE / a.data
LOGDIR = HERE.parent.parent / "logs"; LOGDIR.mkdir(exist_ok=True)
LOG = LOGDIR / f"{a.name}_loop.log"
flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
py = sys.executable.replace("pythonw.exe", "python.exe")


def log(m):
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{datetime.now():%m-%d %H:%M:%S} {m}\n")


def queue_len():
    try:
        return len(json.load(open(DATA / "state.json", encoding="utf-8"))["queue"])
    except Exception:
        return -1


wait = 300
log(f"ループ開始: {cmd}")
while True:
    if (DATA / "STOP_SCRAPE").exists():
        log("STOP_SCRAPEがあるので終了"); break
    if queue_len() == 0:
        log("未取得0件=完了"); break
    t0 = time.time()
    with open(LOGDIR / f"{a.name}_crawl.out", "a", encoding="utf-8") as out:
        rc = subprocess.call([py, "-u", *cmd], cwd=HERE, stdout=out, stderr=subprocess.STDOUT, creationflags=flags,
                             env={**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUTF8": "1"})
    ran = time.time() - t0
    wait = 300 if ran >= 600 else min(wait * 2, 6 * 3600)
    log(f"クローラ終了 rc={rc} 実行{ran/60:.1f}分 未取得{queue_len()}。{wait//60}分後に再実行")
    time.sleep(wait)
