"""束PW(複勝と単勝のオッズの食い違い)の列を作り data/cache/extra_PW.pkl に保存。定義は memos/prereg_pw.md(固定)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_extra_pw
入力: data/keibaodds_timeseries_nar.json(約700MB)。キー (race_id, horse_number)。odds_pre(最後のclock)と10分前の値だけを使う。確定オッズ・結果は使わない。
"""
import json, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
COLS = ["pw_gap", "pw_gap_rel", "pw_d10", "pw_d10_rel"]


def harville_topk(p, k):
    """勝率p(合計1)から、Harvilleの式でk着以内(k=2,3)の確率。"""
    n = len(p); q = p.copy()
    A = p[:, None] * p[None, :] / (1 - p)[:, None]; np.fill_diagonal(A, 0)   # A[i,j]=iが1着,jが2着
    q = q + A.sum(0)
    if k == 3:
        for i in range(n):
            for j in range(n):
                if i != j:
                    t = A[i, j] * p / max(1 - p[i] - p[j], 1e-12); t[i] = t[j] = 0; q = q + t
    return q


def gap(tan, fuku):
    """同じ時点の単勝・複勝下限の配列 → log(複勝の占有率) − log(単勝から見込むk着以内)。欠損が1頭でもあればNone。"""
    if not (np.all(np.isfinite(tan)) and np.all(np.isfinite(fuku)) and (tan > 0).all() and (fuku > 0).all()) or len(tan) < 4: return None
    k = 3 if len(tan) >= 8 else 2
    p = 1 / tan; p = p / p.sum(); s = 1 / fuku; s = s / s.sum() * k
    return np.log(s) - np.log(harville_topk(p, k))


def make(ts):
    rows, bad = [], 0
    num = lambda x: float(x) if x else np.nan
    for rid, v in ts.items():
        L = v["labels"]["tanpuku"]; ck = [i for i, l in enumerate(L) if l["kind"] == "clock"]
        if not ck: continue
        at = lambda key, i: np.array([num(h["series"].get(key)[i]) if h["series"].get(key) and len(h["series"][key]) > i else np.nan for h in hs])
        # 発走対象 = odds_pre の単勝がある馬(取消を除く)
        ent = [(int(n), h) for n, h in v["horses"].items() if len(h["series"].get("tanpuku") or []) > ck[-1] and num(h["series"]["tanpuku"][ck[-1]]) > 0]
        if not ent or [l["label"] for l in v["labels"].get("fukusho_min", [])] != [l["label"] for l in L]: continue
        hs = [h for _, h in ent]; now = gap(at("tanpuku", ck[-1]), at("fukusho_min", ck[-1]))
        if now is None: continue
        c10 = [i for i in ck if L[i]["min_before"] is not None and L[i]["min_before"] >= 10]; d = None
        if c10:
            bad += L[c10[-1]]["min_before"] < L[ck[-1]]["min_before"]; old = gap(at("tanpuku", c10[-1]), at("fukusho_min", c10[-1]))
            d = None if old is None else now - old
        for j, (n, _) in enumerate(ent):
            rows.append((rid, n, now[j], now[j] - now.mean(), np.nan if d is None else d[j], np.nan if d is None else d[j] - d.mean()))
    return pd.DataFrame(rows, columns=["race_id", "horse_number"] + COLS), bad


def main():
    # 検算: 3頭以内の確率の合計=3、2着以内の合計=2、総当たりの結果と一致
    from itertools import permutations
    p = np.array([.4, .25, .15, .12, .08])
    for k in (2, 3):
        b = np.zeros(5)
        for o in permutations(range(5), k):
            x, rem = 1.0, 1.0
            for i in o: x *= p[i] / rem; rem -= p[i]
            for i in o: b[i] += x
        assert np.allclose(b, harville_topk(p, k)) and abs(b.sum() - k) < 1e-9
    ts = json.load(open(os.path.join(root, "data/keibaodds_timeseries_nar.json"))); f, bad = make(ts)
    # 表の全馬をキーに持たせる(複勝の欠けはNaN)
    key = pd.DataFrame([(r, int(n)) for r, v in ts.items() for n in v["horses"]], columns=["race_id", "horse_number"])
    d = key.merge(f, on=["race_id", "horse_number"], how="left", validate="1:1")
    d.to_pickle(os.path.join(root, "data/cache/extra_PW.pkl")); print("時刻違反", bad, d.shape, d[COLS].notna().mean().round(3).to_dict()); print(d[COLS].describe().T.to_string())


if __name__ == "__main__":
    main()
