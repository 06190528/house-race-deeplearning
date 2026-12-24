"""中止馬を含む表の検査(Windowsの work_dnf で実行、約6分)。build_dnf_tables の後に使う。
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.check_leak_dnf
検査: ①表の全列で、中止・失格の馬と完走馬の欠損率の差 ②当日の結果(出走した馬の中)を入れ替えても当日の列が変わらないか ③先のデータを足して変わる列
"""
import json, os, sys
import numpy as np, pandas as pd
from analytical_aI.analysis import check_leak_all as L
from analytical_aI.data.keep_dnf import keep_dnf

def rows(r, shuffle):
    x = json.load(open(os.path.join(L.D, r + ".json"), encoding="utf-8")); i = x["race_info"]; h = x["horses"]; pc = i.get("pace") or {}
    if shuffle:   # 出走した馬(オッズあり)の中だけで結果を入れ替える
        ix = [k for k, q in enumerate(h) if q.get("odds")]; g = np.random.default_rng(int(r) % 2**32).permutation(ix); new = list(h)
        for a, b in zip(ix, g): new[a] = {**h[a], **{k: h[b].get(k) for k in L.RES}}
        h = sorted(new, key=lambda z: z["rank"] if isinstance(z["rank"], int) else 99)
    b = {**{k: i.get(k) for k in ("track_type", "direction", "distance", "weather", "track_condition")}, "race_id": r, "race_first_3f": pc.get("first_3f"), "race_last_3f": pc.get("last_3f")}
    return [{**p, **b} for p in h]

def run(j):
    from analytical_aI.data.preprocessor import preprocess_data
    start, end, day = j; dt = json.load(open(os.path.join(L.root, "data/race_dates.json")))
    rs = sorted(r for r in (f[:-5] for f in os.listdir(L.D) if f.endswith(".json")) if int(r[4:6]) > 10 and r[4:6] != "65" and start <= str(dt.get(r, "0")) <= end)
    raw, _ = keep_dnf([y for r in rs for y in rows(r, str(dt[r]) == day)]); return L.combo5(preprocess_data(raw)[0])

def nan_table():
    from analytical_aI.analysis import eval_nar_t0 as T
    meta = json.load(open(T.META)); d = pd.read_pickle(T.TABLE)
    spec = "P+R+B1+O+M:m_vchg,m_vnew,m_nven,m_lchg,m_vchg3+A:a_age_rt_dev,a_gain180,a_gain365+R2:rt2,rt2_rel,rt2_n,rt2_chg,rt2_diff+T2:t2_chg,t2_n_cur,t2_days_cur,t2_gain,t2_first+F:f_e,f_e_rel,f_nfront,f_ahead,f_lone,f_front_share+MR:mr_rel,mr_chg,mr_gap_mkt,mr_gap_rt,mr_over"
    f = T.feats_of(spec, meta, d)
    p = pd.read_pickle("data/cache/preprocessed.pkl")["df"][["race_id", "horse_id", "horse_number", "date", "dnf"]]
    p["race_id"] = p["race_id"].astype(str); p["prior"] = p.sort_values(["date", "race_id"]).groupby("horse_id").cumcount().clip(upper=6)
    d = d.merge(p[["race_id", "horse_number", "dnf", "prior"]], on=T.KEY, how="left", validate="1:1")
    y = d[d.race_id.isin(set(d[d.dnf].race_id))]; w = y[y.dnf].prior.value_counts(normalize=True)
    print("表", len(d), "行 / 中止・失格", int(d.dnf.sum()), "/ 列", len(f))
    r = {}
    for c in f:
        g = y.assign(n=y[c].isna()).groupby(["prior", "dnf"]).n.mean().unstack()
        r[c] = (y[y.dnf][c].isna().mean() - y[~y.dnf][c].isna().mean(), ((g[True] - g[False]).reindex(w.index) * w).sum())
    r = pd.DataFrame(r, index=["差", "本数をそろえた差"]).T.sort_values("本数をそろえた差")
    print(r.tail(8).round(3).to_string()); print(r.head(4).round(3).to_string())

if __name__ == "__main__":
    nan_table(); L.run = run; L.main()
