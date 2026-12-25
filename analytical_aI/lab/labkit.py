"""学習方法の実験台(NAR・表示5分前オッズ土台・B2の208列)。Windowsの work_lab で動かす。登録 memos/prereg_lab_20261225.md
使い方:
  作成(1回): python labkit.py export      work_t5 の表と束を float32 の行列(X.npy)と meta.pkl にする。2026-12-01以降(前向き専用)は入れない
  実験: import labkit as K
    D = K.load()                 X(memmap, float32), feats, cats(カテゴリ列の番号), race(レース番号), date, y(勝ち), lab(3=1着,2,1,0), odds(5分前), of(確定), rid, hn, hid, venue
    tr, te = K.window(D, i)      選定用の窓 i=0..3 の行番号(学習は窓の開始より前だけ)
    t, v = K.split(D, tr)        学習の末尾10%のレースを検証に分ける(従来と同じ)
    K.softmax(s, D.race[idx])    レース内 softmax
    K.compare({i: p}, name)      p=窓iのtest行の勝率(te と同じ順)。保存済みの B2(5本平均・seed100/200)と勝ち馬log pを比べる。結果は results.jsonl に追記
  確認用の窓 i=4,5(2025-10-19〜2026-11-30)は環境変数 LAB_CONFIRM=1 の時だけ。統括だけが使う。
"""
import os, sys, json, time, pickle
import numpy as np
ROOT = r"C:\Users\meisn\mac-storage\house-race-deeplearning"; LAB = os.path.join(ROOT, "work_lab"); T5 = os.path.join(ROOT, "work_t5")
WINS = [("2023-11-01", "2024-05-01"), ("2024-05-01", "2024-11-01"), ("2024-11-01", "2025-05-14"), ("2025-05-14", "2025-10-19"), ("2025-10-19", "2026-05-14"), ("2026-05-14", "2026-12-01")]
HP = dict(num_leaves=46, learning_rate=0.02424, min_child_samples=27, feature_fraction=0.5770, bagging_fraction=0.8073, bagging_freq=2, lambda_l1=0.2129, lambda_l2=0.9994)


def export():
    import pandas as pd
    sys.path.insert(0, T5); os.chdir(T5)
    from analytical_aI.analysis import eval_nar_t0 as T
    from analytical_aI.data.preprocessor import CAT_COLS
    from analytical_aI.config.hyperparams import BEST_HP
    print("BEST_HP", BEST_HP)
    v = json.load(open(os.path.join(T5, "models/nar_v7/meta.json"), encoding="utf-8"))["variants"]["b2"]
    tm = json.load(open(T.META)); d = pd.read_pickle(T.TABLE)
    d["date"] = pd.to_datetime(d["date"]); order_ok = d["date"].is_monotonic_increasing; print("日付順", order_ok, tm["id"])
    feats = v["features"]; rows = np.flatnonzero((d["date"] < "2026-12-01").values)
    X = np.lib.format.open_memmap(os.path.join(LAB, "X.npy"), "w+", "float32", (len(rows), len(feats)))
    maps = {}; done = 0
    for g in v["spec"].split("+"):   # 束ごとに足して書いて捨てる(メモリ対策)
        fs = T.feats_of(g, tm, d)
        for c in fs:
            j = feats.index(c); s = d[c]
            if s.dtype.kind not in "ifb":
                s = s.astype("category"); maps[c] = [str(x) for x in s.cat.categories]; a = s.cat.codes.values.astype("float32"); a[a < 0] = np.nan
            else: a = s.values.astype("float32")
            X[:, j] = a[rows]; done += 1
        if ":" in g: d.drop(columns=fs, inplace=True)
        print(g[:20], len(fs), flush=True)
    assert done == len(feats)
    X.flush(); k = d.iloc[rows]; race = pd.factorize(k["race_id"])[0]
    assert (np.diff(race) >= 0).all(), "レースの行が連続していない"
    m = dict(feats=feats, cats=[feats.index(c) for c in CAT_COLS if c in feats], maps=maps, race=race, date=k["date"].values, y=(k["label"].values == 3).astype("float32"), lab=k["label"].values.astype(int),
             odds=k["odds_pre"].values.astype(float), of=k["odds"].values.astype(float), rid=k["race_id"].astype(str).values, hn=k["horse_number"].values.astype(int), hid=k["horse_id"].astype(str).values,
             venue=k["race_id"].astype(str).str[4:6].astype(int).values, hp=dict(BEST_HP))
    pickle.dump(m, open(os.path.join(LAB, "meta.pkl"), "wb")); print("X", X.shape, "レース", race.max() + 1, "カテゴリ", [feats[c] for c in m["cats"]], "文字の列", list(maps))


class _D:
    pass


def load():
    D = _D(); D.__dict__.update(pickle.load(open(os.path.join(LAB, "meta.pkl"), "rb"))); D.X = np.load(os.path.join(LAB, "X.npy"), mmap_mode="r")
    inv = 1 / D.odds; D.lpk = np.log(inv / np.bincount(D.race, inv)[D.race]); inv = 1 / D.of; D.lpf = np.log(inv / np.bincount(D.race, inv)[D.race]); return D


def window(D, i):
    if i >= 4 and os.environ.get("LAB_CONFIRM") != "1": raise SystemExit("窓4・5は確認用。統括だけが開く")
    s, e = (np.datetime64(x) for x in WINS[i]); return np.flatnonzero(D.date < s), np.flatnonzero((D.date >= s) & (D.date < e))


def split(D, tr, frac=0.9):
    r = np.unique(D.race[tr]); cut = r[int(len(r) * frac)]; return tr[D.race[tr] < cut], tr[D.race[tr] >= cut]


def softmax(s, race):
    st = np.flatnonzero(np.r_[True, race[1:] != race[:-1]]); sz = np.diff(np.r_[st, len(s)]); e = np.exp(s - np.repeat(np.maximum.reduceat(s, st), sz)); return e / np.repeat(np.add.reduceat(e, st), sz)


def nll(p, y, race):
    """勝ち馬が1頭だけのレースの平均 -log p"""
    n = np.bincount(race - race.min(), y); ok = (n[race - race.min()] == 1) & (y > 0); return float(-np.log(np.clip(p[ok], 1e-12, None)).mean())


def temperature(s, y, race):
    from scipy.optimize import minimize_scalar
    return float(np.exp(minimize_scalar(lambda a: nll(softmax(np.exp(a) * s, race), y, race), bounds=(-3, 3), method="bounded").x))


def base(D, i, name="b2", seed=100):
    """保存済みの B2 / base(5本平均)の予測を te の順に並べて返す"""
    import pandas as pd
    _, te = window(D, i); r = pd.read_pickle(os.path.join(T5, "runs/nar_t5", f"{name}_s{seed}_{WINS[i][0]}.pkl")); p = np.full(len(te), np.nan)
    m = np.isin(D.rid[te], r["race_id"].astype(str).unique()); assert m.sum() == len(r), (m.sum(), len(r)); assert np.allclose(D.odds[te][m], r["o_used"].values); p[m] = r["pm"].values; return p


def _boot(x, n=4000, seed=7):
    g = np.random.default_rng(seed); return np.concatenate([x[g.integers(0, len(x), (200, len(x)))].mean(1) for _ in range(n // 200)])


def diff(D, i, p, q):
    """レースごとの log p勝ち馬 - log q勝ち馬"""
    _, te = window(D, i); r = D.race[te] - D.race[te].min(); n = np.bincount(r, D.y[te]); w = (n[r] == 1) & (D.y[te] > 0) & np.isfinite(p) & np.isfinite(q); return np.log(p[w]) - np.log(q[w])


def compare(D, preds, name, ref=None, note=""):
    """preds={窓: 勝率}。ref 省略時は B2(seed100とseed200の、それぞれ5本平均)との差。改善は正。"""
    z = [diff(D, i, p, ref[i]) if ref is not None else (diff(D, i, p, base(D, i, seed=100)) + diff(D, i, p, base(D, i, seed=200))) / 2 for i, p in sorted(preds.items())]
    x = np.concatenate(z); b = _boot(x); out = dict(name=name, t=time.strftime("%H:%M"), wins=sorted(preds), races=len(x), mean=round(float(x.mean()), 5), lo99=round(float(np.quantile(b, .005)), 5), hi99=round(float(np.quantile(b, .995)), 5), per=[round(float(a.mean()), 5) for a in z],
        vs_final=round(float(np.concatenate([diff(D, i, p, np.exp(D.lpf[window(D, i)[1]])) for i, p in sorted(preds.items())]).mean()), 5), note=note)
    print(json.dumps(out, ensure_ascii=False), flush=True); open(os.path.join(LAB, "results.jsonl"), "a", encoding="utf-8").write(json.dumps(out, ensure_ascii=False) + "\n"); return out


if __name__ == "__main__":
    export() if sys.argv[1:] == ["export"] else print(__doc__)
