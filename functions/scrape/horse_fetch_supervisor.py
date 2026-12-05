"""馬ページ取得の自動運転(ブロック検知・復旧待ち・自動再開)。
使い方: cd functions/scrape && nohup python3 horse_fetch_supervisor.py > ../../logs/horse_supervisor.out 2>&1 &
  (launchdで自動起動: ~/Library/LaunchAgents/local.house-race.horse-fetch.plist。止める: launchctl unload <plist> と pkill -f horse_fetch_supervisor)
適応: ブロック検知のたびに LADDER(4並列2.5秒→3→2→1並列5秒→8→12秒)で1段緩め、レベルは data/cache/sup_level.txt に保存(戻すには削除)。
動作: NAR出走馬(data/cache/horse_ids_nar_needed.txt)→JRA 2024+(horse_ids_jra_2024.txt)の未取得を、4並列・2.5秒間隔で取る。
  - 取得中: _manifest.jsonl を10秒ごとに見て、200以外(400/403/429/503/接続エラー)が直近6件中4件以上なら全停止→冷却。
  - 冷却: 1時間→2時間→4時間(上限6時間)と延ばす。冷却明けに「1リクエストだけ」送り、200なら再開、駄目なら冷却を倍にして待つ。
  - 全て取り終えたら終了。状態は logs/horse_supervisor.out。ブロック中に連打しない(再ブロック・長期化を避ける)。
"""
import json, os, subprocess, sys, time
from datetime import datetime
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
HDIR = os.path.join(ROOT, "functions/scrape/netkeibaHorseRawHtmlData/horse")
MAN = os.path.join(HDIR, "_manifest.jsonl")
LADDER = [(4, "2.5"), (3, "3"), (2, "4"), (1, "5"), (1, "8"), (1, "12")]   # ブロックのたびに1段ずつ緩める(最後の段で固定)
LVFILE = os.path.join(ROOT, "data/cache/sup_level.txt")
def get_level():
    try: return min(int(open(LVFILE).read().strip()), len(LADDER) - 1)
    except Exception: return 0
def bump_level():
    lv = min(get_level() + 1, len(LADDER) - 1); open(LVFILE, "w").write(str(lv)); log(f"ブロックを検知 → 次回は{LADDER[lv][0]}並列・{LADDER[lv][1]}秒間隔に緩める")
SCRAPE = os.path.join(ROOT, "functions/scrape")

def log(m): print(datetime.now().strftime("%m-%d %H:%M:%S"), m, flush=True)

def remaining():
    have = {f[:-5] for f in os.listdir(HDIR) if f.endswith(".html")}
    ids = []
    for fn in ("horse_ids_nar_needed.txt", "horse_ids_jra_2024.txt"):
        ids += [l.strip() for l in open(os.path.join(ROOT, "data/cache", fn)) if l.strip() and l.strip() not in have]
    return list(dict.fromkeys(ids))

def last_lines(n):
    try:
        with open(MAN, "rb") as f:
            f.seek(0, 2); sz = f.tell(); f.seek(max(0, sz - 200 * n))
            return [json.loads(l) for l in f.read().decode().splitlines()[-n:] if l.startswith("{")]
    except Exception:
        return []

def fetch_cmd(idsfile, DELAY):
    return ["caffeinate", "-i", sys.executable, "fetch_netkeiba_horse.py", "--kind", "horse", "--ids-file", idsfile, "--delay", DELAY, "--limit", "100000"]

def probe(ids):
    subprocess.run([sys.executable, "fetch_netkeiba_horse.py", "--kind", "horse", "--ids", ids[0]], cwd=SCRAPE, capture_output=True)
    l = last_lines(1)
    return bool(l) and l[-1]["id"] == ids[0] and l[-1]["status"] == 200

def wait_network():
    import socket
    while True:
        try: socket.getaddrinfo("db.netkeiba.com", 443); return
        except OSError: time.sleep(30)

def run_batch(ids):
    d = os.path.join(ROOT, "data/cache/sup_split"); os.makedirs(d, exist_ok=True)
    procs = []
    WORKERS, DELAY = LADDER[get_level()]
    for k in range(WORKERS):
        fp = os.path.join(d, f"ids_{k}.txt"); open(fp, "w").write("\n".join(ids[k::WORKERS]) + "\n")
        procs.append(subprocess.Popen(fetch_cmd(fp, DELAY), cwd=SCRAPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    log(f"開始: {WORKERS}並列・{DELAY}秒間隔, 残り{len(ids)}頭")
    time.sleep(30)
    while any(p.poll() is None for p in procs):
        recent = last_lines(6)
        if len(recent) >= 6 and sum(r["status"] == -1 for r in recent) >= 4:
            # 接続エラー(-1)=回線・DNSの切断。ブロックではないので、レベルは緩めず、回線が戻るまで待つ
            subprocess.run(["pkill", "-f", "fetch_netkeiba_horse.py --kind horse"])
            log("回線切断を検知: " + str([r["status"] for r in recent]) + " → 全停止(ブロックではない。回線復旧を待つ)")
            wait_network()
            return False
        if len(recent) >= 6 and sum(r["status"] not in (200, -1) for r in recent) >= 4:
            subprocess.run(["pkill", "-f", "fetch_netkeiba_horse.py --kind horse"])
            log("異常検知: " + str([r["status"] for r in recent]) + " → 全停止")
            bump_level()
            return False
        time.sleep(10)
    return True   # 全プロセスが正常終了(全部取った or 403/429等で自停止)

def main():
    cool = 3600
    rec = last_lines(6)
    if rec and all(r["status"] not in (200, -1) for r in rec):   # 起動直後に直近が全て非200なら、まず冷却
        log(f"直近が非200({rec[-1]['status']})。{cool//60}分待つ"); time.sleep(cool)
    while True:
        ids = remaining()
        if not ids: log("全て取得済み。終了"); return
        if probe(ids):
            log("復旧確認(200)"); cool = 3600
            if run_batch(ids):
                if not remaining(): log("完了"); return
                if last_lines(1) and last_lines(1)[-1]["status"] != 200: bump_level()
                time.sleep(600)    # 自停止(403/429等)した場合は10分待って再確認
                continue
        elif last_lines(1) and last_lines(1)[-1]["status"] == -1:
            log("接続エラー(回線)。5分後に再確認"); wait_network(); time.sleep(300); continue
        else:
            log(f"まだブロック中。{cool//60}分待つ")
        time.sleep(cool); cool = min(cool * 2, 6 * 3600)

if __name__ == "__main__":
    main()
