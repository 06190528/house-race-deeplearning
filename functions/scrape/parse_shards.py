"""parse_html_to_json.js を分割して並列に動かす(段階2: 生HTML→JSON)。途中で止めても、変換済みは飛ばして再開できる。

使い方(functions/scrape で): python parse_shards.py --raw raceRawHtmlData_new5 --out raceJson_new5 [--shards 4]
入力: --raw の *.html  出力: --out/<race_id>.json とログ logs/parse_shard<i>.out、終了時に logs/parse_shards.done(件数と終了コード)
前提: node と cheerio(プロジェクト直下の node_modules)。取得中のフォルダに使う場合は、取得完了後にもう一度実行して残りを変換する。
"""
import argparse, os, subprocess, time
from pathlib import Path

H = Path(__file__).resolve().parent
ap = argparse.ArgumentParser()
ap.add_argument("--raw", required=True); ap.add_argument("--out", required=True); ap.add_argument("--shards", type=int, default=4)
a = ap.parse_args()
(H / "logs").mkdir(exist_ok=True)
done = H / "logs" / "parse_shards.done"
done.unlink(missing_ok=True)
t0 = time.time()
flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
ps = []
for i in range(a.shards):
    env = {**os.environ, "RAW_DIR": str(H / a.raw), "OUT_DIR": str(H / a.out), "SHARD": f"{i}/{a.shards}"}
    ps.append(subprocess.Popen(["node", "parse_html_to_json.js"], cwd=H, env=env, creationflags=flags,
                               stdout=open(H / "logs" / f"parse_shard{i}.out", "w", encoding="utf-8"), stderr=subprocess.STDOUT))
rcs = [p.wait() for p in ps]
nh = sum(f.endswith(".html") for f in os.listdir(H / a.raw)); nj = sum(f.endswith(".json") for f in os.listdir(H / a.out))
msg = f"rc={rcs} html={nh} json={nj} {time.time() - t0:.0f}s"
done.write_text(msg, encoding="utf-8"); print(msg)
