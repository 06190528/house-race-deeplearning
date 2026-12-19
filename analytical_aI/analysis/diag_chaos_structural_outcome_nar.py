"""構造的な荒れやすさ Ĥ と 市場の混戦度 H は、実際の結果(人気順と着順)をどれだけ当てているか。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_chaos_structural_outcome_nar   (数秒。先に diag_chaos_structural_nar を実行して data/cache/chaos_structural_T.pkl を作る)
出力: (1)Ĥ・H・両方の5分位別に、勝ち馬の人気順の平均、荒れ率(勝ち馬が4番人気以下)、人気上位3頭の3着内頭数、人気順と着順のSpearman
      (2)「荒れ」を当てる力(AUC): Ĥ単独 / H単独 / 両方(ロジスティック、窓k<=2で学習して窓3で評価の1回)
      (3)見逃し: H・Ĥが共に低い(1強予想)のに荒れた割合と、共に高い(混戦予想)のに1番人気が勝った割合
"""
import os
import numpy as np, pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
T = pd.read_pickle(os.path.join(root, "data/cache/chaos_structural_T.pkl")).dropna(subset=["winpop", "Hh"]).copy()
T["upset"] = (T.winpop >= 4).astype(int)
print(f"{len(T)}レース  荒れ率(勝ち馬が4番人気以下)={T.upset.mean():.3f}  勝ち馬の人気順平均={T.winpop.mean():.2f}")
def tab(col, name):
    q = pd.qcut(T[col], 5, labels=["1低", "2", "3", "4", "5高"])
    o = T.groupby(q, observed=True).agg(レース=("upset", "size"), 勝ち馬の人気順=("winpop", "mean"), 荒れ率=("upset", "mean"), 一番人気勝率=("favwin", "mean"), 上位3頭の3着内頭数=("top3pop", "mean"), 人気順と着順のSpearman=("spear", "mean"))
    print(f"\n== {name}の5分位 ==\n" + o.round(3).to_string())
tab("Hh", "構造Ĥ(オッズ不使用)"); tab("H", "市場H")
tr, te = T[T.w <= 2], T[T.w == 3]
print("\n== 荒れ(勝ち馬が4番人気以下)を当てるAUC: 窓0-2で学習、窓3で評価 ==")
for nm, cols in [("Ĥのみ", ["Hh"]), ("Hのみ", ["H"]), ("H+Ĥ", ["H", "Hh"])]:
    m = LogisticRegression(max_iter=1000).fit(tr[cols], tr.upset); print(f"  {nm}: AUC={roc_auc_score(te.upset, m.predict_proba(te[cols])[:, 1]):.3f}")
hq, sq = T.H.quantile([1 / 3, 2 / 3]), T.Hh.quantile([1 / 3, 2 / 3])
lo = T[(T.H <= hq.iloc[0]) & (T.Hh <= sq.iloc[0])]; hi = T[(T.H >= hq.iloc[1]) & (T.Hh >= sq.iloc[1])]
print(f"\n== 見逃し ==\n  市場も構造も1強予想(両方低): {len(lo)}R、荒れた割合 {lo.upset.mean():.3f}(全体 {T.upset.mean():.3f})、1番人気が負けた割合 {1 - lo.favwin.mean():.3f}")
print(f"  市場も構造も混戦予想(両方高): {len(hi)}R、荒れなかった(勝ち馬が3番人気以内)割合 {1 - hi.upset.mean():.3f}、1番人気が勝った割合 {hi.favwin.mean():.3f}")
