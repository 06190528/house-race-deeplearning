"""eval_pred_with_features.pkl で、馬の属性(年齢・斤量変化・レーティング差など)の区分ごとに、モデル/市場の予測勝率と実際の勝率のずれ(z値)を見る。
使い方: .venv/bin/python3 analytical_aI/analysis/horse_segments_nar.py   (先に align_eval_pred.py)。多数の区分を見るため、|z|<3.5程度は偶然の可能性が高い。
"""
import numpy as np, pandas as pd
a=pd.read_pickle("/Users/kitano/pj/house-race-deeplearning/data/cache/eval_pred_with_features.pkl")
a["mrank"]=a.groupby("race_id").pk.rank(ascending=False,method="first")
a["gap"]=a.pm-a.pk
cont=["age","weight_carried","weight_change","horse_weight","days_since_last_race","class_uplift","horse_career_count","running_style_score","frame_number","horse_number","prev_rank","distance_diff","rt_rel","horse_win_rate_expanding","jockey_win_rate_expanding","prev_speed_index_expanding","field_size","mrank"]
cat=["sex","jockey_changed","jockey_change_upgrade","track_type","venue_code"]
def z(sub,col):
    e=sub[col].sum(); v=(sub[col]*(1-sub[col])).sum(); return (sub.win.sum()-e)/np.sqrt(v)
rows=[]
def add(name,lab,sub):
    if len(sub)<1500: return
    rows.append((name,lab,len(sub),sub.pm.mean(),sub.pk.mean(),sub.win.mean(),z(sub,"pm"),z(sub,"pk")))
for c in cont:
    x=a[c]
    if x.nunique()<=6: g=x
    else: g=pd.qcut(x,5,duplicates="drop")
    for k,sub in a.groupby(g,observed=True): add(c,str(k),sub)
for c in cat:
    for k,sub in a.groupby(a[c].astype(str)): add(c,k,sub)
r=pd.DataFrame(rows,columns=["属性","区分","頭数","モデル予測","市場予測","実際","z_モデル","z_市場"])
r["実-モデル"]=r.実際-r.モデル予測; r["実-市場"]=r.実際-r.市場予測
print("見た区分数",len(r)); print("\n【モデルの較正がずれている区分(|z_モデル|>=3)。市場のずれも併記】")
print(r[r.z_モデル.abs()>=3].sort_values("z_モデル").round(4).to_string(index=False))
print("\n【参考: 市場がずれている区分(|z_市場|>=3)でモデルは小さい=モデルが補正できている】")
print(r[(r.z_市場.abs()>=3)&(r.z_モデル.abs()<3)].sort_values("z_市場").round(4)[["属性","区分","頭数","モデル予測","市場予測","実際","z_モデル","z_市場"]].to_string(index=False))
