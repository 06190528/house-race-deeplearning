"""別のマシン(Windows)で、ローダーのキャッシュキー(元データのmtime由来)が合わない時に、保存済みキーを使って既存の評価を呼ぶラッパー。
使い方: python -m analytical_aI.analysis.run_with_fixed_cache <モジュール名> <そのモジュールの引数...>
  例: python -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra weather_dv2 --cols ... --out runs/x
  data/cache/preprocessed.key(Macで preprocessed.pkl から取り出したキー)を、loader._cache_key の戻り値にするだけ。ローダー・評価コードは変えない。
  注意: キャッシュが古いまま(前処理コードを変えた後)でも使えてしまうので、前処理を変えたら Mac で再作成して送り直す。
"""
import os, runpy, sys
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.data import loader as L
KEY = open(os.path.join(root, "data", "cache", "preprocessed.key")).read().strip()
L._cache_key = lambda data_path: KEY
mod = sys.argv[1]; sys.argv = [mod] + sys.argv[2:]
runpy.run_module(mod, run_name="__main__")
