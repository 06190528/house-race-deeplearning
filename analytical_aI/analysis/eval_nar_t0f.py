"""eval_nar_t0 の compare を、補完を反映した今の基準の表(nar_t0f)で行う。引数・判定・出力は eval_nar_t0 と同じ。
使い方: python -m analytical_aI.analysis.eval_nar_t0f --add MR:mr_rel,mr_chg [--seed-base 100] [--workers 5]
基準は P+R+B1+O+combo5(eval_nar_t0_fill.SPEC)に固定。基準の予測は保存済みがあれば再利用する。
"""
import argparse, os, sys
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis.eval_nar_t0_fill import SPEC

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--add", required=True); ap.add_argument("--seed-base", default="100"); ap.add_argument("--workers", default="5"); a = ap.parse_args()
    T.TABLE, T.META = [os.path.join(T.root, f"data/cache/nar_t0f.{x}") for x in ("pkl", "json")]
    sys.argv = ["eval_nar_t0", "compare", "--base", SPEC, "--cand", f"{SPEC}+{a.add}", "--seed-base", a.seed_base, "--workers", a.workers]; T.main()
