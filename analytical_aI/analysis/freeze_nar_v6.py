"""NAR前向き検証 v6 を固定して保存する。v5 と同じ構成(b1roc・b1rocm)を、競走中止・失格の馬を含む表で学習する。規則は memos/prereg_forward_v6.md。
使い方(Windowsの work_dnf。固定時に1回だけ): python -m analytical_aI.analysis.freeze_nar_v6 --commit <gitのハッシュ>
  確認(何度でも): python -m analytical_aI.analysis.freeze_nar_v6 --check
前提: build_dnf_tables で作った data/cache(nar_t0f.pkl は nar_t0.pkl と同じ内容)。出力: models/nar_v6/<b1roc|b1rocm>/seed{S}.txt と meta.json。上書きしない。
"""
import argparse, json, os
from analytical_aI.analysis import freeze_nar_v5 as V5, eval_nar_t0 as T

V5.OUT = os.path.join(T.root, "models/nar_v6")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--check", action="store_true"); ap.add_argument("--commit"); a = ap.parse_args()
    if a.check:
        V5.check()
    else:
        if not a.commit: ap.error("固定には --commit が要る")
        V5.main(a.commit)
        p = os.path.join(V5.OUT, "meta.json"); m = json.load(open(p, encoding="utf-8"))
        m["note"] = "競走中止・失格の馬を含む表(work_dnf)で学習。規則は memos/prereg_forward_v6.md"
        json.dump(m, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
