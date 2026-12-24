"""追加の束(extra_*)の先読み検査(Windowsの work_dnf、約20分)。
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.check_leak_extras [当日 YYYY-MM-DD]   (先に build_bundle_extras)
仕組み: ../work_shuf に、DAY より後を切り落とし、DAY の結果(着順・タイム・上がり・通過順・賞金・オッズ・人気・着差)をレース内で入れ替え、タイムと上がりを1.1倍した preprocessed.pkl を作って束を作り直す。
DAY の行の値が work_dnf の束と変われば、当日の結果か先のデータの混入。出力: data/cache/leak_extras.json({束: [変わった列]})。
"""
import json, os, shutil, subprocess, sys, time
import numpy as np, pandas as pd
from analytical_aI.analysis.build_bundle_extras import MODS, FILES, ONLY

DAY = pd.Timestamp(sys.argv[1] if len(sys.argv) > 1 else "2025-05-15"); KEY = ["race_id", "horse_number"]
RES = ["rank", "time", "last_3f", "corner_passing", "prize", "odds", "popularity", "margin", "label", "speed_index"]


def make():
    root = os.getcwd(); shuf = os.path.join(os.path.dirname(root), "work_shuf")
    for p in ("data/cache", "logs", "functions/scrape"): os.makedirs(os.path.join(shuf, p), exist_ok=True)
    shutil.copytree("analytical_aI", os.path.join(shuf, "analytical_aI"), dirs_exist_ok=True)
    for f in os.listdir("data"):
        if f != "cache" and f != "keibaodds_timeseries_nar.json": shutil.copy(os.path.join("data", f), os.path.join(shuf, "data", f))
    os.link("data/keibaodds_timeseries_nar.json", os.path.join(shuf, "data/keibaodds_timeseries_nar.json")) if not os.path.exists(os.path.join(shuf, "data/keibaodds_timeseries_nar.json")) else None
    for f in ("pedigree.json", "keibalab/pedigree.json", "netkeiba/pedigree_netkeiba.json"):
        src = os.path.join("functions/scrape", f); dst = os.path.join(shuf, src); os.makedirs(os.path.dirname(dst), exist_ok=True)
        if os.path.exists(src): shutil.copy(src, dst)
    d = pd.read_pickle("data/cache/preprocessed.pkl")["df"]; d = d[d["date"] <= DAY].reset_index(drop=True); g = np.random.default_rng(1)
    ix = d.index[d["date"] == DAY]; res = [c for c in RES if c in d.columns]
    for _, v in d.loc[ix].groupby("race_id").groups.items():
        p = g.permutation(np.asarray(v)); src = d.loc[p, res]
        for c in res: d.loc[v, c] = src[c].values
    for c in ("time", "last_3f"): d.loc[ix, c] = d.loc[ix, c] * 1.1
    pd.to_pickle({"df": d}, os.path.join(shuf, "data/cache/preprocessed.pkl")); print("切り詰め", len(d), "当日", len(ix), flush=True); return shuf


def main():
    shuf = make()
    env = dict(os.environ, PYTHONPATH=shuf, PYTHONUTF8="1")
    for m in MODS:
        if m == "distcond": continue
        t = time.time(); r = subprocess.run([sys.executable, "-u", "-W", "ignore", "-m", f"analytical_aI.analysis.build_extra_{m}"], cwd=shuf, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
        print(m, "OK" if r.returncode == 0 else "失敗 " + (r.stderr.strip().splitlines() or [""])[-1][:200], f"{time.time()-t:.0f}s", flush=True)
    day = pd.read_pickle("data/cache/preprocessed.pkl")["df"]; day = day[day["date"] == DAY][KEY].assign(race_id=lambda q: q.race_id.astype(str))
    cols = json.load(open("data/cache/bundle_cols.json"))["B"]; bad = {}
    for n in FILES:
        if n in ("HH", "distcond"): continue
        p = os.path.join(shuf, f"data/cache/extra_{n}.pkl")
        if n not in cols or not os.path.exists(p): print("検査できない", n, flush=True); bad[n] = cols.get(n, []); continue
        a, b = (pd.read_pickle(q) for q in (f"data/cache/extra_{n}.pkl", p))
        for x in (a, b): x["race_id"] = x["race_id"].astype(str)
        m = day.merge(a[KEY + cols[n]], on=KEY).merge(b[KEY + cols[n]], on=KEY, suffixes=("", "_y"))
        c = {k: float((~np.isclose(m[k].astype(float), m[k + "_y"].astype(float), atol=1e-9, equal_nan=True)).mean()) for k in cols[n]}
        bad[n] = [k for k, v in c.items() if v > 0]; print(n, "行", len(m), "変わった列", {k: round(v, 3) for k, v in c.items() if v > 0}, flush=True)
    json.dump(bad, open("data/cache/leak_extras.json", "w"))


if __name__ == "__main__":
    main()
