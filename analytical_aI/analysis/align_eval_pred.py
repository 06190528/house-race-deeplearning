"""評価予測(runs/nar_O_s100/base_w*.pkl)に、馬の特徴量(馬番つきの元の行)を結合して data/cache/eval_pred_with_features.pkl を作る。
使い方: .venv/bin/python3 analytical_aI/analysis/align_eval_pred.py   (再学習なし。race_id・odds_pre・勝敗の一致を確認して結合。2026-11-26までの予測に合わせる)
"""
import sys, numpy as np, pandas as pd
R="/Users/kitano/pj/house-race-deeplearning"; sys.path.insert(0,R)
from analytical_aI.analysis import eval_v2 as E
from analytical_aI.analysis import eval_v2_preclose as P
from analytical_aI.analysis.eval_nar_screen import WINS_OLD as WINS
from analytical_aI.data.loader import load_and_preprocess_data
from analytical_aI.config.index import DATA_PATH
df,_=load_and_preprocess_data(str(DATA_PATH)); df=df.sort_values(["date","race_id"],kind="stable").reset_index(drop=True)
d=P.build(df,0,False,True)
out=[]
for i,(s0,e0) in enumerate(WINS):
    te=d[(d["date"]>=pd.Timestamp(s0))&(d["date"]<pd.Timestamp(e0))].reset_index(drop=True)
    pr=pd.read_pickle(f"{R}/runs/nar_O_s100/base_w{i}.pkl"); te=te[te["date"]<=pr["date"].max()].reset_index(drop=True)
    _,st=E._race_index(te); valid,_=E._winner_stats(te,st); sizes=np.diff(np.r_[st,len(te)])
    t=te[np.repeat(valid,sizes)].reset_index(drop=True)
    ok=len(t)==len(pr) and (t.race_id.astype(str).values==pr.race_id.astype(str).values).all() and np.allclose(t["odds_pre"].values.astype(float),pr.o_used.values) and ((t["label"].values==3)==pr.win.values).all()
    print("窓",i,len(t),len(pr),"一致",ok,flush=True)
    assert ok
    t=t.copy(); t["pm"]=pr.pm.values; t["pk"]=pr.pk_used.values; t["win"]=pr.win.values; out.append(t)
a=pd.concat(out,ignore_index=True); a.to_pickle(R+"/data/cache/eval_pred_with_features.pkl"); print(a.shape)
