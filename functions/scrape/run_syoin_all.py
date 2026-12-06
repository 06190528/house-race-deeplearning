"""競馬ブック前走インタビュー(fetch_keibabook_syoin.py)を、2025〜2026 → 2024 の順に取り切る(Windows常駐用ラッパー)。
使い方(functions/scrape で): pythonw crawl_loop.py --name syoin --data keibabookSyoinRawHtml -- run_syoin_all.py
動作: 取得は既存スキップなので再実行しても続きから。両方rc=0で終わったら state.json に queue=[] を書き、crawl_loop が完了として止まる。
      止まったら(rc!=0)queue=["x"] を書き、crawl_loop が待ってから再実行する。止める: keibabookSyoinRawHtml/STOP_SCRAPE を作る。
"""
import json, os, subprocess, sys
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "keibabookSyoinRawHtml")
os.makedirs(DATA, exist_ok=True)
rc = 0
for d0, d1 in (("20250101", "20261231"), ("20240101", "20241231")):
    rc = subprocess.call([sys.executable, "-u", os.path.join(HERE, "fetch_keibabook_syoin.py"),
                          "--from", d0, "--to", d1, "--interval", "4"])
    if rc != 0:
        break
json.dump({"queue": [] if rc == 0 else ["x"]}, open(os.path.join(DATA, "state.json"), "w"))
sys.exit(rc)
