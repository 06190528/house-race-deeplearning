#!/usr/bin/env python3
"""発走前オッズ収集(fetch_live_odds.py)を、60秒おきに呼び続ける常駐ループ(Windowsのタスクスケジューラ用)。

使い方(functions/scrape で):
  python live_odds_loop.py                 # 常駐。nar,jra
  python live_odds_loop.py --kind nar      # NARだけ
  止める: functions/scrape/liveOddsRawData/STOP というファイルを置く(次のループで終了)。
ログ: ../../logs/live_odds_loop.out (1行/回。変化があった時だけ詳細)
前提: 同じフォルダの fetch_live_odds.py(requests が無くても動く)。1回の呼び出しは、窓に入っているレースだけ取得して終了。
レース無しの日・時間帯は、日程確認(キャッシュ)以外の通信をしない。403/429/503 は fetch_live_odds.py 側で30分停止する。
"""
import argparse, datetime as dt, os, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
STOP = os.path.join(HERE, "liveOddsRawData", "STOP")
LOG = os.path.join(HERE, "..", "..", "logs", "live_odds_loop.out")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", default="nar,jra")
    ap.add_argument("--interval", type=int, default=60)
    a = ap.parse_args()
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    env = dict(os.environ, PYTHONUTF8="1")
    while not os.path.exists(STOP):
        t0 = time.time()
        r = subprocess.run([sys.executable, "-u", os.path.join(HERE, "fetch_live_odds.py"), "--kind", a.kind],
                           cwd=HERE, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
        out = (r.stdout or "").strip().splitlines()
        quiet = all(("今、保存すべき分は無い" in l) or ("日程" in l and "レース" in l) for l in out) and r.returncode == 0
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(f"{dt.datetime.now():%m-%d %H:%M:%S} rc={r.returncode} " + ("(quiet)" if quiet else "") + "\n")
            if not quiet:
                f.write("\n".join("  " + l for l in out[-15:]) + "\n")
                if r.stderr.strip(): f.write("  ERR " + r.stderr.strip()[-400:] + "\n")
        time.sleep(max(1, a.interval - (time.time() - t0)))
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{dt.datetime.now():%m-%d %H:%M:%S} STOPファイルを検知して終了\n")


if __name__ == "__main__":
    main()
