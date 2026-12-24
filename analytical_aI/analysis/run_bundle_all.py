"""没の特徴量をまとめて基準と比べる(Windowsの work_dnf)。登録 memos/prereg_bundle_all.md
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.run_bundle_all [組の名前…(既定 A B。bundle_cols.json のキー)]   (先に build_bundle_extras)
出力: eval_nar_t0 compare の結果を順に表示(A・B × seed100・200)。予測は runs/nar_t0/<表ID>/ に残る。
"""
import json, subprocess, sys, time
from analytical_aI.analysis.freeze_nar_v5 import SPEC
KEYS = sys.argv[1:] or ["A", "B"]


def spec(k):
    g = json.load(open("data/cache/bundle_cols.json"))[k]
    return SPEC["b1roc"] + "".join(f"+{n}:{','.join(c)}" for n, c in g.items() if c)


if __name__ == "__main__":
    for seed in (100, 200):
        for k in KEYS:
            t = time.time(); print(f"=== {k} seed{seed}", flush=True)
            subprocess.run([sys.executable, "-u", "-W", "ignore", "-m", "analytical_aI.analysis.eval_nar_t0", "compare", "--base", SPEC["b1roc"], "--cand", spec(k), "--seed-base", str(seed), "--workers", "3"], check=True)
            print(f"<<< {k} seed{seed} {time.time() - t:.0f}s", flush=True)
