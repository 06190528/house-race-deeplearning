"""NAR前向き検証 v7 を固定して保存する。b1roc + 没の特徴量(B2、135列)。規則は memos/prereg_forward_v7.md。
使い方(Windowsの work_dnf。固定時に1回だけ): python -m analytical_aI.analysis.freeze_nar_v7 --commit <gitのハッシュ>
  確認(何度でも): python -m analytical_aI.analysis.freeze_nar_v7 --check
前提: build_dnf_tables と build_bundle_extras 済みの data/cache(nar_t0f.pkl, extra_*.pkl, bundle_cols.json)。
出力: models/nar_v7/b2/seed{S}.txt と meta.json。meta.json があれば上書きしない。
"""
import argparse, json, os, sys, time
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
from analytical_aI.analysis import eval_nar_t0 as T, eval_v2 as E, predict_nar_v1 as PR
from analytical_aI.analysis import freeze_nar_v5 as V5
from analytical_aI.analysis.build_bundle_extras import MODS
from analytical_aI.analysis.freeze_nar_v4 import END, SEEDS, probe, sha
from analytical_aI.analysis.run_bundle_all import spec

OUT = os.path.join(T.root, "models/nar_v7"); K = "b2"
CODE = ["build_bundle_extras", "build_extra_mrhh", "build_dnf_tables"] + [f"build_extra_{m}" for m in MODS]


def load(s):
    tm = json.load(open(os.path.join(V5.C, "nar_t0f.json"))); d = pd.read_pickle(os.path.join(V5.C, "nar_t0f.pkl")); d = d[d["date"] < END].reset_index(drop=True)
    f = T.feats_of(s, tm, d); d["odds"] = d["odds_pre"]; return tm, d, f


def code_md5():
    return {m: V5.md5(os.path.join(T.root, "analytical_aI/analysis", m + ".py")) for m in CODE}


def check():
    meta = json.load(open(os.path.join(OUT, "meta.json"), encoding="utf-8")); v = meta["variants"][K]; tm, d, f = load(v["spec"]); te = probe(d)
    assert tm["id"] == meta["table_id"], "表が固定時と違う"; assert f == v["features"], "特徴量の並びが違う"
    for n, h in v["files"].items(): assert sha(os.path.join(OUT, K, n)) == h, f"{n} が変わっている"
    p = PR.predict(te, K, OUT); err = float(np.abs(p - np.array(v["probe_pred"])).max())
    print(f"sha256 一致 {len(v['files'])}本 / 固定時の予測との最大差 {err:.2e} / 作成コードの変更 {[k for k, h in code_md5().items() if meta['code_md5'].get(k) != h]}"); assert err < 1e-9


def main(commit):
    if os.path.exists(os.path.join(OUT, "meta.json")): sys.exit("models/nar_v7/meta.json が既にある。固定済みなので上書きしない。")
    os.environ["EVAL_HP_JSON"] = "{}"; s_ = spec("B2"); tm, d, f = load(s_); assert d["date"].max() < END
    t, v = E._split_train_val(d); v = v.reset_index(drop=True); te = probe(d); os.makedirs(os.path.join(OUT, K), exist_ok=True)
    with ThreadPoolExecutor(max_workers=3) as ex: models = list(ex.map(lambda s: E._fit_one(t, v, f, s, "resid"), SEEDS))
    _, vst = E._race_index(v); a = E._fit_temperature(E._avg_score(models, v, f), v, vst); files = {}; it = [int(m.m.booster_.current_iteration()) for m in models]
    for s, m in zip(SEEDS, models): p = os.path.join(OUT, K, f"seed{s}.txt"); m.m.booster_.save_model(p); files[os.path.basename(p)] = sha(p)
    _, st = E._race_index(te); new = PR._predict(te, K, OUT, f, a); err = float(np.abs(E._softmax(a * E._avg_score(models, te, f), st, len(te)) - new).max())
    print(f"{len(f)}列 温度 {a:.4f} 木 {it} 保存→読込の最大差 {err:.2e}", flush=True); assert err < 1e-9
    meta = {"frozen_on": time.strftime("%F"), "eval_from": "2026-12-25", "note": "没の特徴量をまとめて入れた版。規則は memos/prereg_forward_v7.md", "train_races": int(d.race_id.nunique()),
            "train_date_min": str(d.date.min().date()), "train_date_max": str(d.date.max().date()), "val_date_min": str(v.date.min().date()), "table_id": tm["id"], "seeds": SEEDS,
            "odds_col": "最後のclock時点の単勝オッズ(odds_pre)", "commit": commit, "code_md5": code_md5(),
            "variants": {K: {"spec": s_, "features": f, "temperature": a, "files": files, "best_iters": it, "probe_pred": new.tolist()}}}
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1); print("保存", OUT, meta["train_races"], "レース", meta["train_date_min"], "〜", meta["train_date_max"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--check", action="store_true"); ap.add_argument("--commit"); a = ap.parse_args()
    if not a.check and not a.commit: ap.error("固定には --commit が要る")
    check() if a.check else main(a.commit)
