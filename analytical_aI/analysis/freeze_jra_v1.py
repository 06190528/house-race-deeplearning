"""JRA前向き検証 v1 を固定して保存する。p(P)・pr(+束R)・pro(+束O)を、同じ学習データ・seed・HPで作る。規則は memos/prereg_forward_jra_v1.md。
使い方(固定時に1回だけ): .venv/bin/python3 -m analytical_aI.analysis.freeze_jra_v1      確認(何度でも): ... --check
前提: data/cache/jra_t0.pkl(build_jra_t0)。学習は END より前だけ。出力: models/jra_v1/<p|pr|pro>/seed{S}.txt と meta.json。meta.json があれば上書きしない。
予測: d=build_jra_t0 の表 → d["odds"]=d["odds_pre"] → predict_nar_v1.predict(d, "pro", "models/jra_v1")
"""
import argparse, json, os, subprocess, sys, time
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
HP = {"num_leaves": 31, "min_child_samples": 1000}
os.environ["EVAL_HP_JSON"] = json.dumps(HP)
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import predict_nar_v1 as PR
from analytical_aI.analysis.build_jra_t0 import META, TABLE
from analytical_aI.analysis.freeze_nar_v4 import probe, sha

OUT = os.path.join(T.root, "models/jra_v1"); END = pd.Timestamp("2026-12-01"); SEEDS = [100 + i for i in range(5)]
SPEC = {"p": "P", "pr": "P+R", "pro": "P+R+O"}


def load():
    tm = json.load(open(META)); d = pd.read_pickle(TABLE); assert len(d) == tm["rows"]; d = d[d["date"] < END].reset_index(drop=True)
    fs = {k: T.feats_of(s, tm, d) for k, s in SPEC.items()}; d["odds"] = d["odds_pre"]
    return tm, d, fs


def check():
    meta = json.load(open(os.path.join(OUT, "meta.json"))); tm, d, fs = load(); te = probe(d); same = tm["id"] == meta["table_id"]
    for k, v in meta["variants"].items():
        assert fs[k] == v["features"], "特徴量の並びが違う"
        for f, h in v["files"].items(): assert sha(os.path.join(OUT, k, f)) == h, f"{k}/{f} が変わっている"
        p = PR.predict(te, k, OUT); err = float(np.abs(p - np.array(v["probe_pred"])).max()) if len(p) == len(v["probe_pred"]) else None
        print(f"[{k}] sha256 一致 {len(v['files'])}本 / 固定時の予測との最大差 {err}" + ("" if same else "(表が固定時と違うので、差は出てよい)"))
        if same: assert err is not None and err < 1e-9


def main():
    if os.path.exists(os.path.join(OUT, "meta.json")): sys.exit("models/jra_v1/meta.json が既にある。固定済みなので上書きしない。")
    tm, d, fs = load(); assert d["date"].max() < END and len(fs["p"]) + 7 == len(fs["pr"]) and len(fs["pr"]) + 6 == len(fs["pro"])
    t, v = E._split_train_val(d); v = v.reset_index(drop=True); te = probe(d); course = os.path.join(T.root, "data/race_course_jra.json")
    meta = {"frozen_on": time.strftime("%F"), "eval_from": "2026-12-24", "note": "規則は memos/prereg_forward_jra_v1.md", "train_races": int(d.race_id.nunique()), "train_date_min": str(d.date.min().date()),
            "train_date_max": str(d.date.max().date()), "val_date_min": str(v.date.min().date()), "table_id": tm["id"], "course_sha256": sha(course), "seeds": SEEDS, "hp": HP,
            "odds_col": "最後のclock時点の単勝オッズ(odds_pre)", "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=T.root, text=True).strip(), "variants": {}}
    for k, f in fs.items():
        os.makedirs(os.path.join(OUT, k), exist_ok=True); t0 = time.time()
        with ThreadPoolExecutor(max_workers=5) as ex: models = list(ex.map(lambda s: E._fit_one(t, v, f, s, "resid"), SEEDS))
        q = models[0].m.get_params(); assert all(q[a] == b for a, b in HP.items()), "HPが効いていない"
        _, vst = E._race_index(v); a = E._fit_temperature(E._avg_score(models, v, f), v, vst); files = {}
        for s, m in zip(SEEDS, models):
            p = os.path.join(OUT, k, f"seed{s}.txt"); m.m.booster_.save_model(p); files[os.path.basename(p)] = sha(p)
        _, st = E._race_index(te); mem = E._softmax(a * E._avg_score(models, te, f), st, len(te)); new = PR._predict(te, k, OUT, f, a); err = float(np.abs(mem - new).max()); it = [int(m.m.booster_.current_iteration()) for m in models]
        print(f"[{k}] {len(f)}列 温度 {a:.4f} 木 {it} 保存→読込の最大差 {err:.2e} {time.time() - t0:.0f}s", flush=True); assert err < 1e-9
        meta["variants"][k] = {"spec": SPEC[k], "features": f, "temperature": a, "files": files, "best_iters": it, "probe_pred": new.tolist()}
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w"), ensure_ascii=False, indent=1); print("saved", OUT, meta["train_races"], meta["train_date_min"], meta["train_date_max"], "検証は", meta["val_date_min"], "から")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--check", action="store_true"); check() if ap.parse_args().check else main()
