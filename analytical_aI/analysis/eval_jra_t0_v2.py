"""JRA T-0 の評価(距離・芝ダの欠けを補った表を使う)。計算・判定は eval_nar_t0 と同じで、表と窓だけをJRA用に差し替える。登録 memos/prereg_jra_t0.md
使い方: python -m analytical_aI.analysis.eval_jra_t0_v2 compare --base P --cand P+R [--seed-base 100] [--workers 5]
前提: data/cache/jra_t0.pkl と jra_t0.json(build_jra_t0)。出力: runs/nar_t0/jra_<表のID>/。最終確認用(2025-10-19〜)は評価しない。
"""
import sys
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis.build_jra_t0 import META, TABLE

T.TABLE, T.META = TABLE, META
T.WINS = [("2023-01-01", "2023-09-01"), ("2023-09-01", "2024-05-01"), ("2024-05-01", "2025-01-01"), ("2025-01-01", "2025-10-19")]

if __name__ == "__main__":
    if sys.argv[1:2] != ["compare"]: sys.exit("compare だけ使える(表は build_jra_t0 で作る)")
    T.main()
