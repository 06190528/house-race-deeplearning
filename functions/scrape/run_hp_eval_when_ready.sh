#!/bin/bash
# 馬ページの被覆の関門(NAR行の欠損<1%)を通るまで30分ごとに「再パース→関門確認」を繰り返し、通ったら評価(HP_bundle、1回、基準も取り直す。出力 runs/nar_hp)を実行する。
# 使い方: nohup functions/scrape/run_hp_eval_when_ready.sh > logs/nohup_nar_horseprofile.out 2>&1 &
cd "$(dirname "$0")/../.."
while true; do
  .venv/bin/python3 functions/scrape/parse_netkeiba_horse.py > /dev/null 2>&1
  .venv/bin/python3 -m analytical_aI.analysis.eval_nar_horseprofile; rc=$?
  [ $rc -ne 3 ] && exit $rc
  sleep 1800
done
