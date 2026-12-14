"""固定済みNARモデル(v2 b1r/b1, v1 base)を、指定日のNARレースに当てて、市場と比べる(参考の確認)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.check_nar_day_final --date 2026-12-13
check_nar_v2_period との違い: 発走前オッズ(odds_pre)を保存できていない日用。結果ページの確定オッズ(odds)を odds_pre の代わりに使う。
  → 確定オッズは発走前より情報が多く、モデルの土台・市場の両方が有利になる(差は市場に対する上乗せの目安としては使えるが、実運用の再現ではない)。
出力: 勝ち馬の log p の比較(v2 b1r/b1/v1 base と市場)、レースごとの表(勝ち馬・モデル上位・市場上位)。
"""
import argparse, os, sys
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, root)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import predict_nar_v1 as PR


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--date", required=True); a = ap.parse_args()
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH))
    df = df.sort_values(["date", "race_id"], kind="stable").reset_index(drop=True)
    te = df[(df["date"] == pd.Timestamp(a.date)) & (df["race_id"].str[4:6].astype(int) > 10)].copy()
    te["odds_pre"] = te["odds"]; te = te[te.groupby("race_id")["odds"].transform(lambda s: s.notna().all())].reset_index(drop=True)
    print(f"{a.date}: {te.race_id.nunique()}レース {len(te)}頭(確定オッズを土台に使用)")
    te["pm"] = 1.0 / te["odds"]; te["pm"] = te["pm"] / te.groupby("race_id")["pm"].transform("sum")
    for name, md, var in (("v2_b1r", "models/nar_v2", "b1r"), ("v2_b1", "models/nar_v2", "b1"), ("v1_base", "models/nar_v1", "base")):
        te[name] = PR.predict(te, var, os.path.join(root, md))
    win = te[te["rank"] == 1].drop_duplicates("race_id").set_index("race_id")
    print(f"勝ち馬のあるレース {len(win)}")
    rng = np.random.default_rng(7)
    lp = {k: np.log(win[k]) for k in ["pm", "v2_b1r", "v2_b1", "v1_base"]}
    for k in ["v2_b1r", "v2_b1", "v1_base"]:
        x = (lp[k] - lp["pm"]).values; b = [rng.choice(x, len(x)).mean() for _ in range(2000)]
        print(f"  {k} − 市場(勝ち馬のlog p差): {x.mean():+.4f} 99%CI[{np.quantile(b,.005):+.4f},{np.quantile(b,.995):+.4f}]")
    for k in ["v2_b1r", "pm"]:
        top = te.loc[te.groupby("race_id")[k].idxmax()]; print(f"  {k} の最上位が勝った割合: {(top['rank']==1).mean():.3f} ({int((top['rank']==1).sum())}/{len(top)})")
    # 3着以内に入った割合(最上位)
    for k in ["v2_b1r", "pm"]:
        top = te.loc[te.groupby("race_id")[k].idxmax()]; print(f"  {k} の最上位が3着以内: {(top['rank']<=3).mean():.3f}")
    rows = []
    for rid, g in te.groupby("race_id"):
        w = g[g["rank"] == 1]
        m = g.loc[g["v2_b1r"].idxmax()]; k = g.loc[g["pm"].idxmax()]
        rows.append((rid, len(g), int(w["horse_number"].iloc[0]) if len(w) else None, float(w["odds"].iloc[0]) if len(w) else None,
                     int(m["horse_number"]), int(m["rank"]), round(float(m["v2_b1r"]), 3), int(k["horse_number"]), int(k["rank"])))
    t = pd.DataFrame(rows, columns=["race_id", "頭数", "勝ち馬番", "勝ち馬オッズ", "モデル1位馬番", "その着順", "モデル勝率", "市場1位馬番", "その着順(市場)"])
    pd.set_option("display.width", 200); print(t.to_string(index=False))
    t.to_csv(os.path.join(root, f"memos/logs/nar_day_{a.date}_predictions.csv"), index=False)
    # 参考: モデルの単勝ROI(EV=pm_model×odds>1.10 & p>.03、確定オッズで払戻)
    te["ev"] = te["v2_b1r"] * te["odds"]; m = te[(te["ev"] > 1.10) & (te["v2_b1r"] > 0.03)]
    print(f"参考: v2 b1r で EV>1.10&p>.03 の単勝 {len(m)}点 的中{int((m['rank']==1).sum())} 払戻 {(m['odds'][m['rank']==1].sum()*100)/(len(m)*100)*100 if len(m) else float('nan'):.1f}%(標本が小さい。確定オッズ基準)")


if __name__ == "__main__":
    main()
