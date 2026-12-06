"""
今週末(土・日)のJRAレースについて、netkeiba追い切り評価ページ(全頭の短評+A〜D)のスナップショットを取る。
目的: 評価・短評が「レース前に確定して不変か」を検証する(木曜夜/土曜朝/日曜朝/翌月曜に取り、馬ごとに差分を取る)。
保存先: functions/scrape/oikiriEvalLive/<YYYYMMDD_HHMM>/<race_id>.html (+ _manifest.jsonl)。スナップショットごとに別ディレクトリ(上書きしない)。
使い方:
  python3 snapshot_oikiri_eval_live.py                 # 直近の土・日(今日以降)を対象
  python3 snapshot_oikiri_eval_live.py 20261212 20261213   # 日付を指定
  python3 snapshot_oikiri_eval_live.py --diff          # oikiriEvalLive 内の全スナップショットを、race_id×馬番で比較して不一致を表示
出走表が未確定でレースが一覧に出ない日は0件になる。約25レース/日 → 2.5秒間隔で約3分。
"""
import re, sys, time, urllib.request, subprocess
from datetime import datetime, timedelta
from pathlib import Path

HERE = Path(__file__).parent
LIVE = HERE / "oikiriEvalLive"


def race_ids(d):
    req = urllib.request.Request(f"https://race.netkeiba.com/top/race_list_sub.html?kaisai_date={d}", headers={"User-Agent": "Mozilla/5.0"})
    h = urllib.request.urlopen(req, timeout=30).read().decode("utf-8", "replace")
    return sorted(set(re.findall(r"race_id=(\d{12})", h)))


def diff():
    sys.path.insert(0, str(HERE))
    import parse_oikiri_eval as P
    snaps = sorted(p for p in LIVE.iterdir() if p.is_dir())
    tab = {}
    for s in snaps:
        for f in s.glob("2*.html"):
            for r in P.parse_file(f):
                tab.setdefault((r["race_id"], r["umaban"]), {})[s.name] = (r["comment"], r["grade"])
    n = bad = 0
    for k, v in tab.items():
        if len(v) < 2:
            continue
        n += 1
        if len(set(v.values())) > 1:
            bad += 1
            print(k, v)
    print(f"比較できた馬 {n}頭 / 不一致 {bad}頭 / スナップショット {[s.name for s in snaps]}")


def main():
    if "--diff" in sys.argv:
        return diff()
    days = sys.argv[1:]
    if not days:
        t = datetime.now()
        days = [(t + timedelta(days=i)).strftime("%Y%m%d") for i in range(-2 if t.weekday() == 0 else 0, 8) if (t + timedelta(days=i)).weekday() in (5, 6)]  # 月曜は直前の土日(事後の再取得=差分検証用)も含む
    ids = []
    for d in days:
        ids += race_ids(d); time.sleep(2)
    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    out = LIVE / stamp
    out.mkdir(parents=True, exist_ok=True)
    (out / "ids.txt").write_text("\n".join(ids) + "\n")
    print(f"{days} → {len(ids)}レース → {out}")
    return subprocess.call([sys.executable, str(HERE / "fetch_oikiri_eval_netkeiba.py"), "--ids-file", str(out / "ids.txt"), "--out", str(out), "--start", "2.5", "--floor", "2.0"])


if __name__ == "__main__":
    sys.exit(main())
