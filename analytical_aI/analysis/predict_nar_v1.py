"""NAR前向き検証 v1 の予測(固定済みモデルの読み込み)。
使い方(コードから): from analytical_aI.analysis.predict_nar_v1 import predict, B1_COLS
  p = predict(df, "b1")   # "base" か "b1"
  df: (date, race_id)順に整列し、レース行が連続。列に FEATURE_COLS(+B1_COLS)と odds(=最後のclock時点の単勝オッズ)が要る。
  戻り値: 各馬の勝率(レース内で合計1)。
  手順: 前処理(load_and_preprocess_data)→eval_v2_preclose.build(df, 0, False, True)でodds_preを付ける→odds=odds_preにして predict。
"""
import json, os
import numpy as np
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))

B1_COLS = ["days_since_last_race", "days_since_last_race_relative", "prev_speed_index_expanding", "prev_speed_index_expanding_relative",
           "class_uplift", "horse_quality_win_rate", "horse_avg_race_level", "horse_quality_win_rate_relative",
           "jockey_changed", "jockey_change_upgrade"]


def predict(df, variant, model_dir=None):
    import lightgbm as lgb
    from analytical_aI.analysis import eval_v2 as E
    model_dir = model_dir or os.path.join(root, "models/nar_v1")
    meta = json.load(open(os.path.join(model_dir, "meta.json"))) if os.path.exists(os.path.join(model_dir, "meta.json")) else None
    fs = meta["variants"][variant]["features"] if meta else None
    a = meta["variants"][variant]["temperature"] if meta else None
    return _predict(df, variant, model_dir, fs, a)


def _predict(df, variant, model_dir, fs, a):
    import lightgbm as lgb
    from analytical_aI.analysis import eval_v2 as E
    if fs is None:   # 固定スクリプトの検証中(meta未保存)は、保存済みtxtから特徴量名を読む
        b = lgb.Booster(model_file=os.path.join(model_dir, variant, "seed100.txt")); fs = b.feature_name()
    boosters = [lgb.Booster(model_file=os.path.join(model_dir, variant, f)) for f in sorted(os.listdir(os.path.join(model_dir, variant))) if f.endswith(".txt")]
    d = df.reset_index(drop=True)
    _, st = E._race_index(d)
    sc = np.mean([b.predict(d[fs]) for b in boosters], axis=0) + E._market_logp(d, st)
    if a is None:
        raise RuntimeError("温度aが未取得(meta.jsonが必要)")
    return E._softmax(a * sc, st, len(d))
