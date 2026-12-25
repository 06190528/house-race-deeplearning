"""発走 K=5 分以上前(取得元の表示)のオッズだけで、表・束O・束PW を作り直す。登録 memos/prereg_t5.md
使い方(Windows の本体フォルダ): .venv-win\\Scripts\\python.exe analytical_aI\\analysis\\build_t5.py
work_t5 を作る。オッズを使う nar_t0・extra_O・extra_PW と時系列は新規に作り、他の列は work_dnf からハードリンク(読むだけ)。
"""
import json, os, shutil, subprocess, sys
import numpy as np, pandas as pd

K = 5; SRC, DST = "work_dnf", "work_t5"; MAKE = {"extra_O.pkl", "extra_PW.pkl", "nar_t0.pkl", "nar_t0.json", "nar_t0f.pkl", "nar_t0f.json"}
TS = "data/keibaodds_timeseries_nar.json"


def cut():
    ts = json.load(open(os.path.join(SRC, TS), encoding="utf-8")); drop = 0
    for v in ts.values():
        keep = {k: [i for i, l in enumerate(lab) if not (l["kind"] == "clock" and (l["min_before"] is None or l["min_before"] < K))] for k, lab in v["labels"].items()}
        for h in v["horses"].values():
            for k, idx in keep.items():
                s = h["series"].get(k)
                if s:
                    h["series"][k] = [s[i] for i in idx if i < len(s)]
        drop += sum(len(v["labels"][k]) - len(idx) for k, idx in keep.items())
        v["labels"] = {k: [v["labels"][k][i] for i in idx] for k, idx in keep.items()}
    json.dump(ts, open(os.path.join(DST, TS), "w", encoding="utf-8"), ensure_ascii=False); print("時系列 切り落とした時点", drop, flush=True)


def main():
    os.makedirs(os.path.join(DST, "data/cache"), exist_ok=True); os.makedirs(os.path.join(DST, "logs"), exist_ok=True)
    shutil.copytree(os.path.join(SRC, "analytical_aI"), os.path.join(DST, "analytical_aI"), dirs_exist_ok=True)
    for f in os.listdir(os.path.join(SRC, "data")):
        p = os.path.join(SRC, "data", f)
        if os.path.isfile(p) and "keibaodds_timeseries" not in f:
            shutil.copy(p, os.path.join(DST, "data", f))
    for f in os.listdir(os.path.join(SRC, "data/cache")):
        dst = os.path.join(DST, "data/cache", f)
        if f == "preprocessed.pkl" or (f.startswith("extra_") and f.endswith(".pkl") and f not in MAKE):
            if not os.path.exists(dst):
                os.link(os.path.join(SRC, "data/cache", f), dst)
        elif f == "bundle_cols.json":
            shutil.copy(os.path.join(SRC, "data/cache", f), dst)
    shutil.copytree("models/nar_v7", os.path.join(DST, "models/nar_v7"), dirs_exist_ok=True) if os.path.isdir("models/nar_v7") else shutil.copytree(os.path.join(SRC, "models/nar_v7"), os.path.join(DST, "models/nar_v7"), dirs_exist_ok=True)
    cut()
    env = dict(os.environ, PYTHONPATH=os.path.abspath(DST), PYTHONUTF8="1")
    for args in (["build_extra_o"], ["eval_nar_t0", "build"], ["build_extra_pw"]):
        r = subprocess.run([sys.executable, "-u", "-W", "ignore", "-m", "analytical_aI.analysis." + args[0], *args[1:]], cwd=DST, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
        print(args[0], "OK" if r.returncode == 0 else "失敗 " + r.stderr[-800:], (r.stdout.splitlines() or [""])[0][:200], flush=True)
        if r.returncode:
            sys.exit(1)
    # 点検: オッズ系以外の列が旧表と同じ / 新しい odds_pre が切った時系列の最後の clock と同じ
    a, b = (pd.read_pickle(os.path.join(x, "data/cache/nar_t0.pkl")) for x in (SRC, DST))
    key = ["race_id", "horse_number"]; m = a.merge(b, on=key, suffixes=("", "__new"))
    odds_cols = {"odds_pre"} | {c for c in a.columns if c.startswith("o_")}
    bad = [c for c in a.columns if c not in key and c not in odds_cols and c + "__new" in m.columns and not m[c].astype(object).fillna("-").equals(m[c + "__new"].astype(object).fillna("-"))]
    ts = json.load(open(os.path.join(DST, TS), encoding="utf-8")); miss = 0
    for r in b.sample(300, random_state=1).itertuples():
        v = ts[str(r.race_id)]; i = [j for j, l in enumerate(v["labels"]["tanpuku"]) if l["kind"] == "clock"][-1]
        miss += not np.isclose(float(v["horses"][str(r.horse_number)]["series"]["tanpuku"][i]), r.odds_pre)
    print(f"行 旧{len(a)} 新{len(b)} 共通{len(m)} レース 新{b.race_id.nunique()} / オッズ系以外で違う列 {bad} / odds_pre の抜き取り不一致 {miss}/300 / odds_pre が前と違う馬 {float((~np.isclose(m.odds_pre, m.odds_pre__new)).mean()):.3f}")


if __name__ == "__main__":
    main()
