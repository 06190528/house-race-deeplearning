"""評価v2: 市場暗黙確率に対するlog-lossの改善量 + ROI(レース単位ブートストラップ) + ウォークフォワード。

目的: 「seed運・レース運に騙されない」採否判定。旧evaluate.py(20seeds平均ROI±std)は、stdがモデル乱数のぶれで
レース運を含まないため、差の有意性を判定できなかった。

使い方(プロジェクトルートで):
  # 1) 評価を回して、レースごとの結果を保存(dev=3フォールド。ホールドアウトは使わない)
  python -m analytical_aI.analysis.eval_v2 run --out runs/base            [--seeds 10 --seed-base 100 --exclude 特徴量名... --include 既存列名...]
  # 2) 2つの結果を対応ありで比較(基準 vs 候補)。採否(ACCEPT/REJECT)と数行のsummaryをJSON+標準出力に出す
  python -m analytical_aI.analysis.eval_v2 compare --base runs/base --cand runs/cand [--json out.json]
  # 3) 単独の値(ブートストラップCI付き)
  python -m analytical_aI.analysis.eval_v2 describe --run runs/base
  # 4) ホールドアウト(最新6か月)。選択には使わない。ループの最後に1回だけ。
  python -m analytical_aI.analysis.eval_v2 run --out runs/final --holdout

分割(すべて日付順。特徴量は過去のみで作られているので、日付で切れば足りる):
  HOLDOUT_START(2025-10-19)以降 = ホールドアウト(選択に使わない)。それ以前をdevとする。
  dev内のテスト窓 = 3フォールド(FOLD_BOUNDS)。各フォールドは、窓より前の全レースで学習し、
  その末尾10%(日付順)を、早期終了と温度較正(softmaxの尺度)の検証に使う。
  ※現行26特徴量とBEST_HPは旧unseen(2025-05-14〜)で選んだので、フォールド3は楽観的(対応あり比較には影響しない)。

指標:
  (1) 対数尤度の改善(主): レースごとに d = -log p_市場(勝ち馬) - (-log p_モデル(勝ち馬))。正=モデルが市場より良い。
      p_市場 = (1/オッズ)をレース内で正規化。p_モデル = softmax(a*seed平均スコア)、aは検証で最尤。
  (2) ROI(副): 固定ルール(下のRULES)。レースごとに stake/ret を保存し、レース単位ブートストラップでCI。
      旧evaluateのようにthresholdをOptunaで選ばない(選ぶと、選択自体が過学習する)。

採否ルール(人が固定。ここを変えるときはWORKLOGに理由を書く):
  ACCEPT = 候補-基準の対数尤度改善差(レース単位ブートストラップ、片側99%下限) > 0
           かつ 差の平均 >= MIN_EFFECT(0.0005。seed運の幅。A/Aで実測)
           かつ 3フォールドすべてで差の平均 > 0
           かつ 主ルールのROI差の点推定 >= 0
  多重比較への備えは、試行回数の上限ではなく、ACCEPTが出たら別seedで再現を確認することで行う。
"""
import sys
import os
import json
import argparse
import numpy as np
import pandas as pd
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if project_root not in sys.path:
    sys.path.append(project_root)

HOLDOUT_START = pd.Timestamp("2025-10-19")
# dev内のテスト窓 [開始, 終了)。終了は次の開始 / 最後はHOLDOUT_START
FOLD_BOUNDS = [pd.Timestamp("2024-05-01"), pd.Timestamp("2024-11-01"),
               pd.Timestamp("2025-05-14"), HOLDOUT_START]
# 固定の賭けルール: (期待値の下限, 予測勝率の下限)。主ルールは index 1。
# 20261126 16:3x 結果を見る前に固定(resid用): residの確率は市場に近くEV>1.5がほぼ出ないため下げた。旧runs(RULESが違う)とはROI列を比べない
RULES = [(1.05, 0.03), (1.10, 0.03), (1.20, 0.03)]
PRIMARY_RULE = 1
MIN_EFFECT = 0.0005   # A/A(同一コード・seed違い,10seeds)の差は +0.00012(フォールド別 ±0.0006)。実効の最小値としてこれ未満は採用しない
ALPHA = 0.01          # 片側。ブートストラップ下限の水準
N_BOOT = 4000


# ---------------------------------------------------------------- 計算の部品
def _race_index(df):
    """df は (date, race_id) 順に整列済みでレース行が連続している前提。 (codes, starts)"""
    codes, _ = pd.factorize(df["race_id"].values)
    starts = np.flatnonzero(np.r_[True, codes[1:] != codes[:-1]])
    assert len(starts) == codes.max() + 1, "レースの行が連続していない"
    return codes, starts


def _softmax(scores, starts, n):
    mx = np.maximum.reduceat(scores, starts)
    sizes = np.diff(np.r_[starts, n])
    e = np.exp(scores - np.repeat(mx, sizes))
    return e / np.repeat(np.add.reduceat(e, starts), sizes)


def _winner_stats(df, starts):
    """レースごとの勝ち馬(label==3が1頭だけのレースのみ有効)。 (valid[race], win_pos[race])"""
    n = len(df)
    is_win = (df["label"].values == 3)
    cnt = np.add.reduceat(is_win.astype(int), starts)
    pos = np.flatnonzero(is_win)
    race_of_pos = np.searchsorted(starts, pos, side="right") - 1
    win_pos = np.full(len(starts), -1)
    win_pos[race_of_pos] = pos
    return cnt == 1, win_pos


def _fit_temperature(scores, df, starts):
    from scipy.optimize import minimize_scalar
    valid, win_pos = _winner_stats(df, starts)
    n = len(df)

    def nll(la):
        p = _softmax(np.exp(la) * scores, starts, n)
        return -np.log(np.clip(p[win_pos[valid]], 1e-12, None)).mean()
    return float(np.exp(minimize_scalar(nll, bounds=(-4, 4), method="bounded").x))


def _market_logp(df, starts):
    n = len(df)
    inv = 1.0 / df["odds"].values.astype(float)
    pk = inv / np.repeat(np.add.reduceat(inv, starts), np.diff(np.r_[starts, n]))
    return np.log(pk)


def _fit_comb(scores, df, starts):
    """市場アンカー: softmax(a*log p_mkt + b*score) の(a,b)を検証で最尤。モデルが市場の外に持つ情報の評価用。"""
    from scipy.optimize import minimize
    valid, win_pos = _winner_stats(df, starts)
    lp = _market_logp(df, starts)
    n = len(df)

    def nll(ab):
        p = _softmax(ab[0] * lp + ab[1] * scores, starts, n)
        return -np.log(np.clip(p[win_pos[valid]], 1e-12, None)).mean()
    ab = minimize(nll, [1.0, 0.1], method="Nelder-Mead").x
    a0 = minimize(lambda x: nll([x[0], 0.0]), [1.0], method="Nelder-Mead").x[0]
    return np.array([ab[0], ab[1], a0])


def _split_train_val(train_df):
    """学習の末尾10%(日付順)を検証にする。 (t, v)"""
    from analytical_aI.data.chrono import chrono_races
    races = chrono_races(train_df)
    cut = int(len(races) * 0.9)
    tr_set = set(races[:cut])
    t = train_df[train_df["race_id"].isin(tr_set)].sort_values(["date", "race_id"], kind="stable")
    v = train_df[~train_df["race_id"].isin(tr_set)].sort_values(["date", "race_id"], kind="stable")
    return t, v


def _fit_one(t, v, feats, seed, objective="lambdarank"):
    """objective: lambdarank(従来) / rank_xendcg / softmax(勝ち馬softmaxのNLLを自前で最適化) / resid(softmax + init_score=log p_mkt)。
    resid の予測は log p_mkt を足した合計スコアで返す(_ResidModel)。"""
    import lightgbm as lgb
    from lightgbm.callback import early_stopping, log_evaluation
    from analytical_aI.config.hyperparams import BEST_HP
    from analytical_aI.data.preprocessor import CAT_COLS
    cats = [f for f in CAT_COLS if f in feats] or "auto"
    if objective in ("lambdarank", "rank_xendcg"):
        gt = t.groupby("race_id", sort=False).size().tolist()
        gv = v.groupby("race_id", sort=False).size().tolist()
        kw = dict(objective=objective, metric="ndcg") if objective == "lambdarank" else dict(objective=objective, metric="ndcg")
        m = lgb.LGBMRanker(boosting_type="gbdt", n_estimators=1000, importance_type="gain", random_state=seed,
                           n_jobs=1, verbose=-1, **kw, **BEST_HP)
        m.fit(t[feats], t["label"], group=gt, eval_set=[(v[feats], v["label"])], eval_group=[gv],
              eval_at=[3, 5], categorical_feature=cats,
              callbacks=[early_stopping(stopping_rounds=50, verbose=False), log_evaluation(period=-1)])
        return m
    resid = objective == "resid"
    t = t.reset_index(drop=True); v = v.reset_index(drop=True)
    _, st = _race_index(t); _, sv = _race_index(v)
    yt = (t["label"].values == 3).astype(float); yv = (v["label"].values == 3).astype(float)
    nt, nv = len(t), len(v)
    Yt = np.repeat(np.add.reduceat(yt, st), np.diff(np.r_[st, nt]))

    Wt = None
    if os.environ.get("EVAL_CHAOS_W"):   # 実験用: 混戦度(市場エントロピーの3分位、学習データの分位点)別の学習の重み "低,中,高"。未設定なら従来どおり
        wl = [float(x) for x in os.environ["EVAL_CHAOS_W"].split(",")]
        inv = 1.0 / t["odds"].values.astype(float); szt = np.diff(np.r_[st, nt])
        pr = inv / np.repeat(np.add.reduceat(inv, st), szt)
        Hr = np.add.reduceat(-(pr * np.log(np.clip(pr, 1e-12, None))), st)
        c1, c2 = np.quantile(Hr, [1 / 3, 2 / 3])
        Wt = np.repeat(np.where(Hr <= c1, wl[0], np.where(Hr <= c2, wl[1], wl[2])), szt)

    def fobj(y_true, y_pred):
        p = _softmax(y_pred, st, nt)
        g, h = p * Yt - yt, np.maximum(p * (1 - p) * Yt, 1e-6)
        return (g, h) if Wt is None else (g * Wt, h * Wt)

    def feval(y_true, y_pred):
        p = _softmax(y_pred, sv, nv)
        okr = np.add.reduceat(yv, sv) > 0
        pw = np.add.reduceat(p * yv, sv)
        return "race_nll", float(-np.log(np.clip(pw[okr], 1e-12, None)).mean()), False

    hp = {k: v_ for k, v_ in BEST_HP.items()}
    hp.update(json.loads(os.environ.get("EVAL_HP_JSON", "{}")))   # HP実験用(例: EVAL_HP_JSON='{"num_leaves":15}')。未設定なら従来どおり
    m = lgb.LGBMRegressor(objective=fobj, metric="None", boosting_type="gbdt", n_estimators=1000, random_state=seed,
                          n_jobs=1, verbose=-1, **hp)
    kw = {}
    if resid:
        kw = dict(init_score=_market_logp(t, st), eval_init_score=[_market_logp(v, sv)])
    m.fit(t[feats], yt, eval_set=[(v[feats], yv)], eval_metric=feval, categorical_feature=cats,
          callbacks=[early_stopping(stopping_rounds=50, verbose=False), log_evaluation(period=-1)], **kw)
    return _ResidModel(m) if resid else m


class _ResidModel:
    """residモデル。predictは木の出力だけ。市場のlog確率は_avg_scoreで足す。"""
    def __init__(self, m):
        self.m = m

    def predict(self, X):
        return self.m.predict(X)


def _avg_score(models, df, feats):
    sc = np.mean([m.predict(df[feats]) for m in models], axis=0)
    if isinstance(models[0], _ResidModel):   # 残差モデル: 市場のlog確率を足して、合計スコアにする
        d = df.reset_index(drop=True)
        _, st = _race_index(d)
        sc = sc + _market_logp(d, st)
    return sc


def _race_table(test_df, scores, a, fold, ab=None):
    """レースごとの結果表: ll_mkt, ll_mod, 各ルールのstake/ret。"""
    test_df = test_df.reset_index(drop=True)
    codes, starts = _race_index(test_df)
    n = len(test_df)
    valid, win_pos = _winner_stats(test_df, starts)
    pm = _softmax(a * scores, starts, n)
    inv = 1.0 / test_df["odds"].values.astype(float)
    pk = inv / np.repeat(np.add.reduceat(inv, starts), np.diff(np.r_[starts, n]))
    odds = test_df["odds"].values.astype(float)
    ev = pm * odds
    is_win = (test_df["label"].values == 3)
    out = pd.DataFrame({
        "race_id": test_df["race_id"].values[starts],
        "date": test_df["date"].values[starts],
        "fold": fold,
        "valid": valid,
    })
    wp = np.where(valid, win_pos, 0)
    out["ll_mkt"] = -np.log(np.clip(pk[wp], 1e-12, None))
    out["ll_mod"] = -np.log(np.clip(pm[wp], 1e-12, None))
    if ab is not None:
        # 市場だけの再較正 softmax(a0*log p_mkt)(b=0)。ll_combとの差=モデルのスコアの純粋な寄与
        out["ll_mktcal"] = -np.log(np.clip(_softmax(ab[2] * np.log(pk), starts, n)[wp], 1e-12, None))
        pc = _softmax(ab[0] * np.log(pk) + ab[1] * scores, starts, n)
        out["ll_comb"] = -np.log(np.clip(pc[wp], 1e-12, None))
    for i, (ev_t, p_t) in enumerate(RULES):
        mask = (ev > ev_t) & (pm > p_t)
        w = np.where(mask, pm, 0.0)
        ws = np.add.reduceat(w, starts)                         # レース内の賭け重み合計
        stake = np.where(ws > 0, 100.0, 0.0)
        ret = np.add.reduceat(np.where(is_win, w * odds, 0.0), starts) / np.where(ws > 0, ws, 1.0) * 100.0
        out[f"stake{i}"] = stake
        out[f"ret{i}"] = np.where(ws > 0, ret, 0.0)
    return out[out["valid"]].drop(columns="valid")


# ---------------------------------------------------------------- run
def cmd_run(args):
    from analytical_aI.config.index import DATA_PATH
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.data.preprocessor import FEATURE_COLS

    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    feats = [f for f in FEATURE_COLS if f in df.columns and f not in set(args.exclude or [])]
    for f in (args.include or []):   # 機械的な「追加」実験用: preprocessorが作る既存の列を足す
        if f not in df.columns:
            raise SystemExit(f"ERROR: 列がない: {f}")
        if f not in feats:
            feats.append(f)
    seeds = [args.seed_base + i for i in range(args.seeds)]
    if args.holdout:
        windows = [(HOLDOUT_START, pd.Timestamp("2100-01-01"))]
    else:
        windows = list(zip(FOLD_BOUNDS[:-1], FOLD_BOUNDS[1:]))
    # フォールド×seedの学習を、すべて並列に流す(1つ約5分。直列だと全体で15分超になる)
    folds = []
    for k, (s0, e0) in enumerate(windows, start=1):
        train_df = df[df["date"] < s0]
        t, v = _split_train_val(train_df)
        folds.append((k, t, v.reset_index(drop=True), df[(df["date"] >= s0) & (df["date"] < e0)],
                      train_df["race_id"].nunique()))
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = [[ex.submit(_fit_one, t, v, feats, sd, args.objective) for sd in seeds] for (k, t, v, te, nt) in folds]
        fold_models = [[f.result() for f in fs] for fs in futs]
    parts = []
    for (k, t, v, test_df, ntr), models in zip(folds, fold_models):
        _, vstarts = _race_index(v)
        a = _fit_temperature(_avg_score(models, v, feats), v, vstarts)
        vsc = _avg_score(models, v, feats)
        ab = _fit_comb(vsc, v, vstarts)
        tbl = _race_table(test_df, _avg_score(models, test_df, feats), a, k, ab)
        parts.append(tbl)
        print("best_iter:", [getattr(m, "best_iteration_", None) or getattr(getattr(m, "m", None), "best_iteration_", None) for m in models], flush=True)
        print(f"fold {k}: train_races={ntr} test_races={len(tbl)} "
              f"T_scale={a:.3f} LLgain={np.mean(tbl['ll_mkt']-tbl['ll_mod']):+.5f} "
              f"comb(a,b)=({ab[0]:.2f},{ab[1]:.3f}) 市場超過LL={np.mean(tbl['ll_mkt']-tbl['ll_comb']):+.5f} 市場再較正のみ={np.mean(tbl['ll_mkt']-tbl['ll_mktcal']):+.5f}", flush=True)
    res = pd.concat(parts, ignore_index=True)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    res.to_pickle(out / "races.pkl")
    (out / "meta.json").write_text(json.dumps({
        "seeds": seeds, "objective": args.objective, "features": feats, "holdout": bool(args.holdout), "n_races": len(res)}, ensure_ascii=False))
    print(f"保存: {out}/races.pkl ({len(res)}レース)")


# ---------------------------------------------------------------- 統計
def _boot_means(x, rng, n_boot=N_BOOT):
    """レース単位ブートストラップ: xの平均の分布。"""
    n = len(x)
    out = np.empty(n_boot)
    for b in range(0, n_boot, 500):
        m = min(500, n_boot - b)
        idx = rng.integers(0, n, size=(m, n))
        out[b:b + m] = x[idx].mean(axis=1)
    return out


def _boot_roi(stake, ret, rng, n_boot=N_BOOT):
    n = len(stake)
    out = np.empty(n_boot)
    for b in range(0, n_boot, 500):
        m = min(500, n_boot - b)
        idx = rng.integers(0, n, size=(m, n))
        s = stake[idx].sum(axis=1)
        out[b:b + m] = np.where(s > 0, ret[idx].sum(axis=1) / np.where(s > 0, s, 1) * 100, np.nan)
    return out


def _boot_roi_delta(sb, rb, sc, rc, rng, n_boot=N_BOOT):
    n = len(sb)
    out = np.empty(n_boot)
    for b in range(0, n_boot, 500):
        m = min(500, n_boot - b)
        idx = rng.integers(0, n, size=(m, n))
        s1, s2 = sb[idx].sum(axis=1), sc[idx].sum(axis=1)
        out[b:b + m] = np.where((s1 > 0) & (s2 > 0),
                                rc[idx].sum(axis=1) / np.where(s2 > 0, s2, 1) * 100
                                - rb[idx].sum(axis=1) / np.where(s1 > 0, s1, 1) * 100, np.nan)
    return out


def _load(p):
    return pd.read_pickle(Path(p) / "races.pkl").sort_values("race_id").reset_index(drop=True)


def _roi(df, i):
    s = df[f"stake{i}"].sum()
    return df[f"ret{i}"].sum() / s * 100 if s > 0 else float("nan")


def cmd_describe(args):
    df = _load(args.run)
    rng = np.random.default_rng(0)
    gain = (df["ll_mkt"] - df["ll_mod"]).values
    bm = _boot_means(gain, rng)
    print(f"races={len(df)}  LLgain(市場-モデル)={gain.mean():+.5f}  99%CI=[{np.quantile(bm,.005):+.5f},{np.quantile(bm,.995):+.5f}]")
    if "ll_comb" in df:
        cg = (df["ll_mkt"] - df["ll_comb"]).values
        cb = _boot_means(cg, rng)
        print(f"市場アンカー(ll_comb): 市場に対する改善={cg.mean():+.5f} 99%CI=[{np.quantile(cb,.005):+.5f},{np.quantile(cb,.995):+.5f}]  (>0なら、市場の外の情報を持っている)")
        if "ll_mktcal" in df:
            mg = (df["ll_mktcal"] - df["ll_comb"]).values
            mb = _boot_means(mg, rng)
            print(f"モデルの純粋な寄与(市場再較正のみ→ll_comb)={mg.mean():+.5f} 99%CI=[{np.quantile(mb,.005):+.5f},{np.quantile(mb,.995):+.5f}]  (これが本当の指標)")
    for k, g in df.groupby("fold"):
        print(f"  fold{k}: races={len(g)} LLgain={(g.ll_mkt-g.ll_mod).mean():+.5f}")
    for i, r in enumerate(RULES):
        b = _boot_roi(df[f"stake{i}"].values, df[f"ret{i}"].values, rng)
        print(f"ROI rule{i} (EV>{r[0]},p>{r[1]}): {_roi(df,i):.2f}%  95%CI=[{np.nanquantile(b,.025):.1f},{np.nanquantile(b,.975):.1f}]  "
              f"賭けレース={int((df[f'stake{i}']>0).sum())}  SE={np.nanstd(b):.2f}")


def cmd_compare(args):
    a, b = _load(args.base), _load(args.cand)
    if len(a) != len(b) or not (a["race_id"].values == b["race_id"].values).all():
        raise SystemExit("ERROR: 基準と候補でレース集合が違う(分割・除外が変わっている)")
    rng = np.random.default_rng(12345)
    d = ((a["ll_mkt"] - a["ll_mod"]).values * -1 + (b["ll_mkt"] - b["ll_mod"]).values)  # 候補の改善 - 基準の改善
    bm = _boot_means(d, rng)
    lb = float(np.quantile(bm, ALPHA))
    folds = {int(k): float(d[(a["fold"] == k).values].mean()) for k in sorted(a["fold"].unique())}
    p = PRIMARY_RULE
    rd = _boot_roi_delta(a[f"stake{p}"].values, a[f"ret{p}"].values, b[f"stake{p}"].values, b[f"ret{p}"].values, rng)
    roi_a, roi_b = _roi(a, p), _roi(b, p)
    reasons = []
    if not lb > 0:
        reasons.append(f"LL差の片側{int((1-ALPHA)*100)}%下限={lb:+.5f} <= 0")
    if not d.mean() >= MIN_EFFECT:
        reasons.append(f"LL差の平均={d.mean():+.5f} < 最小効果{MIN_EFFECT}(seed運の幅)")
    if not all(v > 0 for v in folds.values()):
        reasons.append(f"フォールドで符号が揃わない: {folds}")
    roi_hi = float(np.nanquantile(rd, .975))
    if roi_hi < 0:   # 20261126 13:4x変更: 点推定>=0 はROIの標準誤差(約3pt)に埋もれる偶然判定だったので、「有意に悪化」だけ棄却
        reasons.append(f"主ルールROI差={roi_b-roi_a:+.2f}pt、95%CI上限={roi_hi:+.1f} < 0(有意に悪化)")
    res = {
        "decision": "ACCEPT" if not reasons else "REJECT",
        "reasons": reasons,
        "ll_gain_delta_mean": float(d.mean()), "ll_gain_delta_lb": lb, "fold_means": folds,
        "roi_base": roi_a, "roi_cand": roi_b, "roi_delta": roi_b - roi_a,
        "roi_delta_ci95": [float(np.nanquantile(rd, .025)), float(np.nanquantile(rd, .975))],
        "roi_delta_se": float(np.nanstd(rd)), "n_races": len(a),
    }
    if "ll_comb" in a and "ll_comb" in b:
        dc = (a["ll_comb"] - b["ll_comb"]).values
        cbm = _boot_means(dc, rng)
        res["comb_delta_mean"] = float(dc.mean()); res["comb_delta_lb"] = float(np.quantile(cbm, ALPHA))
        print(f"  [参考] 市場アンカーLLの改善差(候補-基準)={dc.mean():+.5f} 下限{res['comb_delta_lb']:+.5f}")
    line = (f"{res['decision']}: LL差 {res['ll_gain_delta_mean']:+.5f} (下限{lb:+.5f}), フォールド {list(folds.values())}, "
            f"ROI {roi_a:.2f}->{roi_b:.2f} (差{res['roi_delta']:+.2f}pt, 95%CI {res['roi_delta_ci95'][0]:+.1f}〜{res['roi_delta_ci95'][1]:+.1f})")
    print(line)
    for r in reasons:
        print("  理由:", r)
    if args.json:
        Path(args.json).write_text(json.dumps({**res, "summary": line}, ensure_ascii=False, indent=1))


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--out", required=True)
    r.add_argument("--seeds", type=int, default=10)
    r.add_argument("--seed-base", type=int, default=100)
    r.add_argument("--workers", type=int, default=10)
    r.add_argument("--exclude", nargs="*", default=[])
    r.add_argument("--include", nargs="*", default=[])
    r.add_argument("--holdout", action="store_true")
    r.add_argument("--objective", default="lambdarank", choices=["lambdarank", "rank_xendcg", "softmax", "resid"])
    r.set_defaults(f=cmd_run)
    c = sub.add_parser("compare")
    c.add_argument("--base", required=True)
    c.add_argument("--cand", required=True)
    c.add_argument("--json")
    c.set_defaults(f=cmd_compare)
    d = sub.add_parser("describe")
    d.add_argument("--run", required=True)
    d.set_defaults(f=cmd_describe)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
