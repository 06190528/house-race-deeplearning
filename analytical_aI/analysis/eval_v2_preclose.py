"""締切前オッズ(発走N分前)を土台にしたresidと、確定オッズを土台にしたresidを、同じJRAレース集合で比べる(探索用)。
使い方: python -m analytical_aI.analysis.eval_v2_preclose --minutes 10 [--seeds 5 --workers 10]
  data/keibaodds_timeseries.json の at_min_before[N] を使う(全頭に値があるレースのみ)。
  学習<2025-10-19、テスト>=2025-10-19。avg_odds/popularity_change(市場由来)は両方で除外。
出力: 各バリアントの対数尤度(対「自分の土台」「確定オッズ市場」)、ROI(T-Nで賭け、確定オッズで払戻)。
"""
import argparse, json, os, sys
import numpy as np, pandas as pd
from concurrent.futures import ThreadPoolExecutor
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E

EXTRA_COLS = []
DROP = {"avg_odds", "popularity_change"}


MULTI_COLS = [f"vr_{t}" for t in ("huku", "wide", "umaren", "umatan", "trio", "tierce")] + [f"mo_{t}" for t in ("huku", "wide", "umaren", "umatan")]


def add_multi(df):
    """最後のclock時点の券種別 投票率比 log(vr_t/vr_単勝) と 最小オッズ差 log(mo_t)-log(mo_単勝)(data/keibaodds_multi.json)"""
    mu = json.load(open(os.path.join(root, "data/keibaodds_multi.json")))
    rows = []
    for r, n in zip(df["race_id"], df["horse_number"]):
        h = (mu.get(r) or {}).get(str(int(n))) or {}
        tan = h.get("tanpuku") or [None, None]
        row = []
        for t in ("huku", "wide", "umaren", "umatan", "trio", "tierce"):
            x = h.get(t)
            row.append(float(np.log(x[1] / tan[1])) if x and x[1] and tan[1] else np.nan)
        for t in ("huku", "wide", "umaren", "umatan"):
            x = h.get(t)
            row.append(float(np.log(x[0] / tan[0])) if x and x[0] and tan[0] else np.nan)
        rows.append(row)
    arr = np.array(rows, dtype=float)
    for j, c in enumerate(MULTI_COLS):
        df[c] = arr[:, j]
    return df


def build(df, minutes, moves=False, nar=False):
    ts = json.load(open(os.path.join(root, "data/keibaodds_timeseries_nar.json" if nar else "data/keibaodds_timeseries.json")))
    m = {}
    mv = {}   # (race_id, horse_number) -> [lm_30, lm_60, lm_early, lm_last]
    for rid, v in ts.items():
        clock_idx = [i for i, l in enumerate(v["labels"]["tanpuku"]) if l["kind"] == "clock"]
        for hn, h in v["horses"].items():
            if minutes == 0:   # 0=「最終オッズ」の直前の最後のclock時点(発走1〜2分前が中央値)
                ser = (h.get("series") or {}).get("tanpuku") or []
                o = ser[clock_idx[-1]] if clock_idx and len(ser) > clock_idx[-1] else None
                if o:
                    m[(rid, int(hn))] = float(o)
                    if moves:
                        mb = [l["min_before"] for l in v["labels"]["tanpuku"]]
                        def at(N):
                            c = [i for i in clock_idx if mb[i] is not None and mb[i] >= N and i < len(ser) and ser[i]]
                            return ser[c[-1]] if c else None
                        o30, o60, e = at(30), at(60), (ser[clock_idx[0]] if clock_idx else None)
                        prev = ser[clock_idx[-2]] if len(clock_idx) > 1 and len(ser) > clock_idx[-2] else None
                        f = lambda a: float(np.log(o / a)) if a else np.nan
                        mv[(rid, int(hn))] = [f(o30), f(o60), f(e), f(prev)]
                continue
            s = (h.get("at_min_before") or {}).get(str(minutes))
            if s and s.get("odds"):
                m[(rid, int(hn))] = float(s["odds"])
    vc = df["race_id"].str[4:6].astype(int)
    df = df[(vc > 10) if nar else (vc <= 10)].copy()
    df["odds_pre"] = [m.get((r, int(n)), np.nan) for r, n in zip(df["race_id"], df["horse_number"])]
    ok = df.groupby("race_id")["odds_pre"].transform(lambda s: s.notna().all())
    df = df[ok].reset_index(drop=True)
    if moves:
        arr = np.array([mv.get((r, int(n)), [np.nan] * 4) for r, n in zip(df["race_id"], df["horse_number"])], dtype=float)
        for j, c in enumerate(["lm_30", "lm_60", "lm_early", "lm_last"]):
            df[c] = arr[:, j]
    return df


def fit_predict(train, test, feats, seeds, workers, odds_col):
    tr, te = train.copy(), test.copy()
    tr["odds_final"], te["odds_final"] = tr["odds"], te["odds"]
    tr["odds"], te["odds"] = tr[odds_col], te[odds_col]
    t, v = E._split_train_val(tr)
    v = v.reset_index(drop=True); te = te.reset_index(drop=True)
    with ThreadPoolExecutor(max_workers=workers) as ex:
        models = [f.result() for f in [ex.submit(E._fit_one, t, v, feats, s, "resid") for s in seeds]]
    _, vst = E._race_index(v); a = E._fit_temperature(E._avg_score(models, v, feats), v, vst)
    sc = E._avg_score(models, te, feats)
    _, st = E._race_index(te); n = len(te)
    pm = E._softmax(a * sc, st, n)
    sizes = np.diff(np.r_[st, n])
    def norm(o):
        inv = 1.0 / o
        return inv / np.repeat(np.add.reduceat(inv, st), sizes)
    out = pd.DataFrame({"race_id": te["race_id"], "date": te["date"], "win": te["label"].values == 3, "pm": pm,
                        "pk_used": norm(te["odds"].values.astype(float)), "pk_final": norm(te["odds_final"].values.astype(float)),
                        "o_used": te["odds"].values.astype(float), "o_final": te["odds_final"].values.astype(float)})
    valid, _ = E._winner_stats(te, st)
    return out[np.repeat(valid, sizes)].reset_index(drop=True)


def summarize(name, d, rng):
    w = d[d.win].drop_duplicates("race_id").set_index("race_id")
    def ci(x):
        b = E._boot_means(x.values, rng); return f"{x.mean():+.5f} 99%CI[{np.quantile(b,.005):+.5f},{np.quantile(b,.995):+.5f}]"
    print(f"== {name}  races={len(w)}")
    print("  対自分の土台(モデルlog p − 土台log p):", ci(np.log(w.pm) - np.log(w.pk_used)))
    print("  対 確定オッズ市場(実運用の本当の基準)  :", ci(np.log(w.pm) - np.log(w.pk_final)))
    codes = pd.factorize(d.race_id)[0]
    for ev_t, p_t in [(1.00, .03), (1.05, .03), (1.10, .03)]:
        m = ((d.pm * d.o_used) > ev_t) & (d.pm > p_t)
        stake = m.values * 100.0; ret = stake * d.o_final.values * d.win.values   # 払戻は確定オッズ
        if stake.sum() == 0: print(f"  ROI EV>{ev_t}: 賭けなし"); continue
        k = codes.max() + 1
        s_ = np.bincount(codes, stake, k); r_ = np.bincount(codes, ret, k)
        idx = rng.integers(0, k, (2000, k)); ss = s_[idx].sum(1); rr = r_[idx].sum(1)
        x = np.where(ss > 0, rr / np.where(ss > 0, ss, 1) * 100, np.nan)
        print(f"  ROI EV>{ev_t}&p>.03: {ret.sum()/stake.sum()*100:6.1f}% 95%CI[{np.nanquantile(x,.025):.1f},{np.nanquantile(x,.975):.1f}] 賭け馬{int(m.sum())}")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--minutes", type=int, default=10)
    ap.add_argument("--seeds", type=int, default=5); ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--out", default="runs/preclose"); ap.add_argument("--moves", action="store_true"); ap.add_argument("--nar", action="store_true", help="NAR(keibaodds_timeseries_nar.json)で行う"); ap.add_argument("--extra", nargs="*", default=[], help="追加列 例: trackbias:x_in_7d"); ap.add_argument("--multi", action="store_true", help="券種別の投票率比・最小オッズ差を特徴量に追加"); ap.add_argument("--walk", action="store_true", help="4窓のウォークフォワード(2024-05〜)。Pのみ"); a = ap.parse_args()
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    d = build(df, a.minutes, a.moves, a.nar)
    for ex in a.extra:
        nm, cols = ex.split(':'); cols = cols.split(','); xf = pd.read_pickle(os.path.join(root, f'data/cache/extra_{nm}.pkl'))[['race_id', 'horse_number'] + cols]
        xf['horse_number'] = xf['horse_number'].astype(int); n0 = len(d); d = d.merge(xf, on=['race_id', 'horse_number'], how='left'); assert len(d) == n0
        EXTRA_COLS.extend(cols)
    feats = [f for f in FEATURE_COLS if f in d.columns and f not in DROP]
    if a.moves:
        feats += ["lm_30", "lm_60", "lm_early", "lm_last"]
    feats += EXTRA_COLS
    if a.multi:
        d = add_multi(d); feats += MULTI_COLS
    train = d[d["date"] < E.HOLDOUT_START]; test = d[d["date"] >= E.HOLDOUT_START]
    print(f"JRA T-{a.minutes}分あり: 学習{train.race_id.nunique()}レース テスト{test.race_id.nunique()}レース 特徴量{len(feats)}", flush=True)
    seeds = [100 + i for i in range(a.seeds)]
    rng = np.random.default_rng(11)
    if a.walk:
        wins = [("2024-05-01", "2024-11-01"), ("2024-11-01", "2025-05-14"), ("2025-05-14", "2025-10-19"), ("2025-10-19", "2100-01-01")]
        for s0, e0 in wins:
            tr = d[d["date"] < pd.Timestamp(s0)]; te = d[(d["date"] >= pd.Timestamp(s0)) & (d["date"] < pd.Timestamp(e0))]
            r = fit_predict(tr, te, feats, seeds, a.workers, "odds_pre")
            print(f"--- 窓 {s0}〜{e0} 学習{tr.race_id.nunique()}レース", flush=True)
            summarize(f"P{'+動き' if a.moves else ''}{'+券種' if a.multi else ''}: T-{a.minutes}", r, rng)
        return
    os.makedirs(a.out, exist_ok=True)
    variants = (("F: 確定オッズ土台", "odds"), (f"P: T-{a.minutes}分オッズ土台", "odds_pre"))
    if a.moves:
        variants = variants[1:]   # 動き特徴量付きはP側のみ
    for name, col in variants:
        r = fit_predict(train, test, feats, seeds, a.workers, col)
        r.to_pickle(os.path.join(a.out, f"{name[0]}_{a.minutes}{'_mv' if a.moves else ''}.pkl"))
        summarize(name, r, rng)

if __name__ == "__main__":
    main()
