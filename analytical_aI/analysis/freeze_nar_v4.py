"""NAR前向き検証 v4 を固定して保存する。b1r(P+R+B1)・b1ro(+束O 6列)・b1roc(+combo5 24列)を、同じ学習データ・seedで作る。規則は memos/prereg_forward_v4.md。
使い方(固定時に1回だけ): .venv/bin/python3 -m analytical_aI.analysis.freeze_nar_v4
  確認(何度でも):        ... --check    保存済みモデルのsha256と、固定時の予測の指紋が再現するかを見る
前提: data/cache/nar_t0.pkl(eval_nar_t0 build)と extra_{M,A,R2,T2,F}.pkl が最新。学習は END より前だけ(END以降は予測の一致確認にも使わない)。
出力: models/nar_v4/<b1r|b1ro|b1roc>/seed{S}.txt と meta.json(特徴量・組の指定・温度・学習範囲・sha256・予測の指紋)。meta.json があれば上書きしない。
予測: d=表を読む → feats_of(meta["variants"][v]["spec"], 表のmeta, d) で列を足す → d["odds"]=d["odds_pre"] → predict_nar_v1.predict(d, v, "models/nar_v4")
"""
import argparse, hashlib, json, os, subprocess, sys, time
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_nar_t0 as T
from analytical_aI.analysis import predict_nar_v1 as PR

OUT = os.path.join(root, "models/nar_v4"); END = pd.Timestamp("2026-12-13"); SEEDS = [100 + i for i in range(5)]
COMBO5 = ("M:m_vchg,m_vnew,m_nven,m_lchg,m_vchg3+A:a_age_rt_dev,a_gain180,a_gain365+R2:rt2,rt2_rel,rt2_n,rt2_chg,rt2_diff"
          "+T2:t2_chg,t2_n_cur,t2_days_cur,t2_gain,t2_first+F:f_e,f_e_rel,f_nfront,f_ahead,f_lone,f_front_share")
SPEC = {"b1r": "P+R+B1", "b1ro": "P+R+B1+O", "b1roc": "P+R+B1+O+" + COMBO5}
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()


def load():
    tm = json.load(open(T.META)); d = pd.read_pickle(T.TABLE); d = d[d["date"] < END].reset_index(drop=True)
    fs = {k: T.feats_of(s, tm, d) for k, s in SPEC.items()}; d["odds"] = d["odds_pre"]
    return tm, d, fs


def probe(d):
    """予測の一致確認に使う、学習範囲の末尾500レース(結果は使わない)。"""
    ids = d["race_id"].drop_duplicates().tail(500); return d[d["race_id"].isin(set(ids))].reset_index(drop=True)


def check():
    meta = json.load(open(os.path.join(OUT, "meta.json"))); tm, d, fs = load(); te = probe(d)
    for k, v in meta["variants"].items():
        assert fs[k] == v["features"], "特徴量の並びが違う"
        for f, h in v["files"].items(): assert sha(os.path.join(OUT, k, f)) == h, f"{k}/{f} が変わっている"
        p = PR.predict(te, k, OUT); s = pd.Series(p).groupby(te["race_id"].values).sum()
        same = tm["id"] == meta["table_id"]; err = float(np.abs(p - np.array(v["probe_pred"])).max()) if len(p) == len(v["probe_pred"]) else None
        print(f"[{k}] sha256 一致 {len(v['files'])}本 / レース内の合計 {s.min():.6f}〜{s.max():.6f} / 固定時の予測との最大差 {err}" + ("" if same else "(表が固定時と違うので、差は出てよい)"))
        if same: assert err is not None and err < 1e-9


def main():
    if os.path.exists(os.path.join(OUT, "meta.json")): sys.exit("models/nar_v4/meta.json が既にある。固定済みなので上書きしない。")
    tm, d, fs = load(); assert d["date"].max() < END; assert len(fs["b1r"]) + 6 == len(fs["b1ro"]) and len(fs["b1ro"]) + 24 == len(fs["b1roc"])
    t, v = E._split_train_val(d); v = v.reset_index(drop=True); te = probe(d)
    meta = {"frozen_on": time.strftime("%F"), "eval_from": "2026-12-24", "note": "b1roとb1rの差は束Oの6列だけ、b1rocとb1roの差は combo5 の24列だけ。規則は memos/prereg_forward_v4.md", "train_races": int(d.race_id.nunique()),
            "train_date_min": str(d.date.min().date()), "train_date_max": str(d.date.max().date()), "val_date_min": str(v.date.min().date()), "table_id": tm["id"], "seeds": SEEDS,
            "odds_col": "最後のclock時点の単勝オッズ(odds_pre)", "extra_md5": {n: hashlib.md5(open(os.path.join(root, f"data/cache/extra_{n}.pkl"), "rb").read()).hexdigest() for n in ("M", "A", "R2", "T2", "F")},
            "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(), "variants": {}}
    for k, f in fs.items():
        os.makedirs(os.path.join(OUT, k), exist_ok=True); t0 = time.time()
        with ThreadPoolExecutor(max_workers=5) as ex: models = list(ex.map(lambda s: E._fit_one(t, v, f, s, "resid"), SEEDS))
        _, vst = E._race_index(v); a = E._fit_temperature(E._avg_score(models, v, f), v, vst); files = {}
        for s, m in zip(SEEDS, models):
            p = os.path.join(OUT, k, f"seed{s}.txt"); m.m.booster_.save_model(p); files[os.path.basename(p)] = sha(p)
        _, st = E._race_index(te); mem = E._softmax(a * E._avg_score(models, te, f), st, len(te)); new = PR._predict(te, k, OUT, f, a); err = float(np.abs(mem - new).max())
        print(f"[{k}] {len(f)}列 温度 {a:.4f} 木 {[int(m.m.booster_.current_iteration()) for m in models]} 保存→読込の最大差 {err:.2e} {time.time() - t0:.0f}s", flush=True); assert err < 1e-9
        meta["variants"][k] = {"spec": SPEC[k], "features": f, "temperature": a, "files": files, "best_iters": [int(m.m.booster_.current_iteration()) for m in models], "probe_pred": new.tolist()}
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w"), ensure_ascii=False, indent=1)
    print("saved", OUT, meta["train_races"], meta["train_date_min"], meta["train_date_max"], "検証は", meta["val_date_min"], "から")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--check", action="store_true"); check() if ap.parse_args().check else main()
