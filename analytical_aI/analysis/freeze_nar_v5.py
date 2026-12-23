"""NAR前向き検証 v5 を固定して保存する。b1roc(P+R+B1+O+combo5)と b1rocm(+束MR 5列)を、同じ学習データ・seedで作る。規則は memos/prereg_forward_v5.md。
使い方(固定時に1回だけ。Windows): python -m analytical_aI.analysis.freeze_nar_v5 --commit <gitのハッシュ>
  確認(何度でも。Windows):          python -m analytical_aI.analysis.freeze_nar_v5 --check    sha256と、固定時の予測の指紋が再現するかを見る
前提: data/cache/nar_t0f.pkl(build_nar_t0_fill)・extra_MR.pkl と mrhh_pre.json(build_extra_mrhh)。学習は END より前だけ。
出力: models/nar_v5/<b1roc|b1rocm>/seed{S}.txt と meta.json。meta.json があれば上書きしない。予測の手順は freeze_nar_v4 と同じで model_dir だけ変える。
"""
import argparse, hashlib, json, os, sys, time
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
from analytical_aI.analysis import eval_nar_t0 as T, eval_v2 as E, predict_nar_v1 as PR
from analytical_aI.analysis.build_extra_mrhh import MR
from analytical_aI.analysis.eval_nar_t0_fill import SPEC as BASE
from analytical_aI.analysis.freeze_nar_v4 import END, SEEDS, probe, sha

C = os.path.join(T.root, "data/cache"); OUT = os.path.join(T.root, "models/nar_v5"); SPEC = {"b1roc": BASE, "b1rocm": BASE + "+MR:" + ",".join(MR)}
md5 = lambda p: hashlib.md5(open(p, "rb").read()).hexdigest()


def load():
    tm = json.load(open(os.path.join(C, "nar_t0f.json"))); d = pd.read_pickle(os.path.join(C, "nar_t0f.pkl")); d = d[d["date"] < END].reset_index(drop=True)
    fs = {k: T.feats_of(s, tm, d) for k, s in SPEC.items()}; d["odds"] = d["odds_pre"]; return tm, d, fs


def check():
    meta = json.load(open(os.path.join(OUT, "meta.json"), encoding="utf-8")); tm, d, fs = load(); te = probe(d); assert tm["id"] == meta["table_id"], "表が固定時と違う"
    for k, v in meta["variants"].items():
        assert fs[k] == v["features"], "特徴量の並びが違う"
        for f, h in v["files"].items(): assert sha(os.path.join(OUT, k, f)) == h, f"{k}/{f} が変わっている"
        p = PR.predict(te, k, OUT); err = float(np.abs(p - np.array(v["probe_pred"])).max()); s = pd.Series(p).groupby(te["race_id"].values).sum()
        print(f"[{k}] sha256 一致 {len(v['files'])}本 / レース内の合計 {s.min():.6f}〜{s.max():.6f} / 固定時の予測との最大差 {err:.2e}"); assert err < 1e-9


def main(commit):
    if os.path.exists(os.path.join(OUT, "meta.json")): sys.exit("models/nar_v5/meta.json が既にある。固定済みなので上書きしない。")
    os.environ["EVAL_HP_JSON"] = "{}"; tm, d, fs = load(); assert d["date"].max() < END and fs["b1rocm"] == fs["b1roc"] + ["MR__" + c for c in MR]
    t, v = E._split_train_val(d); v = v.reset_index(drop=True); te = probe(d); pre = json.load(open(os.path.join(C, "mrhh_pre.json")))
    meta = {"frozen_on": time.strftime("%F"), "eval_from": "2026-12-25", "note": "差は束MRの5列だけ。規則は memos/prereg_forward_v5.md", "train_races": int(d.race_id.nunique()), "train_date_min": str(d.date.min().date()),
            "train_date_max": str(d.date.max().date()), "val_date_min": str(v.date.min().date()), "table_id": tm["id"], "seeds": SEEDS, "odds_col": "最後のclock時点の単勝オッズ(odds_pre)", "commit": commit,
            "mr": {"kmin": pre["kmin"], "n0": pre["n0"], "coef": pre["coef"], "extra_md5": md5(os.path.join(C, "extra_MR.pkl"))}, "variants": {}}
    for k, f in fs.items():
        os.makedirs(os.path.join(OUT, k), exist_ok=True); t0 = time.time()
        with ThreadPoolExecutor(max_workers=5) as ex: models = list(ex.map(lambda s: E._fit_one(t, v, f, s, "resid"), SEEDS))
        _, vst = E._race_index(v); a = E._fit_temperature(E._avg_score(models, v, f), v, vst); files = {}; it = [int(m.m.booster_.current_iteration()) for m in models]
        for s, m in zip(SEEDS, models): p = os.path.join(OUT, k, f"seed{s}.txt"); m.m.booster_.save_model(p); files[os.path.basename(p)] = sha(p)
        _, st = E._race_index(te); new = PR._predict(te, k, OUT, f, a); err = float(np.abs(E._softmax(a * E._avg_score(models, te, f), st, len(te)) - new).max())
        print(f"[{k}] {len(f)}列 温度 {a:.4f} 木 {it} 保存→読込の最大差 {err:.2e} {time.time() - t0:.0f}s", flush=True); assert err < 1e-9
        meta["variants"][k] = {"spec": SPEC[k], "features": f, "temperature": a, "files": files, "best_iters": it, "probe_pred": new.tolist()}
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1); print("保存", OUT, meta["train_races"], "レース", meta["train_date_min"], "〜", meta["train_date_max"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--check", action="store_true"); ap.add_argument("--commit"); a = ap.parse_args()
    if not a.check and not a.commit: ap.error("固定には --commit が要る")
    check() if a.check else main(a.commit)
