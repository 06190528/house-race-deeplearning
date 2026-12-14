"""評価の予測(runs/<out>/base_w*.pkl)を使い、較正(予測勝率の帯ごとの実際の勝率)と、区分別(場・距離・馬場・頭数・月など)のモデル-市場差を見る。
使い方: .venv/bin/python3 analytical_aI/analysis/calib_segments_nar.py   (入力 runs/nar_O_s100/base_w0..3.pkl。出力は標準出力)
注意: 「勝ち馬の人気帯」別は、結果で絞っているので偏る(穴馬が勝ったレースではモデルが不利に見える)。較正表を見ること。馬単位の属性(年齢・斤量変化など)は、予測pklに馬番が無く結合できない。
"""
import sys, numpy as np, pandas as pd
sys.path.insert(0,__import__("os").path.abspath(__import__("os").path.join(__import__("os").path.dirname(__file__),"..","..")))
from analytical_aI.data.loader import load_and_preprocess_data
from analytical_aI.config.index import DATA_PATH
df,_=load_and_preprocess_data(str(DATA_PATH))
rc=df.drop_duplicates("race_id").set_index("race_id")[["venue_code","track_type","distance","track_condition","field_size","race_number","race_grade"]]
rc.index=rc.index.astype(str)
b=pd.concat([pd.read_pickle(f"runs/nar_O_s100/base_w{i}.pkl") for i in range(4)],ignore_index=True)
b["race_id"]=b.race_id.astype(str)
# 較正: 馬単位
b["lm"]=np.log(b.pm.clip(1e-9)); b["lk"]=np.log(b.pk_used.clip(1e-9))
print("馬行",len(b),"レース",b.race_id.nunique(),b.date.min().date(),"〜",b.date.max().date())
print("\n【較正】予測勝率の帯ごと(モデル/市場の予測平均 vs 実際の勝率)")
bins=[0,.02,.05,.1,.2,.3,.5,.7,1.0]
for nm,c in (("モデル","pm"),("市場","pk_used")):
    g=b.groupby(pd.cut(b[c],bins),observed=True).agg(n=("win","size"),予測=(c,"mean"),実際=("win","mean"))
    g["差(実-予)"]=g.実際-g.予測; print(nm); print(g.round(4).to_string())
w=b[b.win].drop_duplicates("race_id").set_index("race_id")
w["d"]=w.lm-w.lk; w=w.join(rc)
print("\n勝ち馬のlog p: モデル %.4f 市場 %.4f 差 %+.4f (n=%d)"%(w.lm.mean(),w.lk.mean(),w.d.mean(),len(w)))
w["dist"]=pd.cut(w.distance,[0,1100,1400,1700,2000,9999]); w["fs"]=pd.cut(w.field_size,[0,7,9,11,13,20]); w["yr"]=w.date.dt.year; w["mon"]=w.date.dt.month
w["mkt勝ち馬の人気帯"]=pd.cut(w.o_used,[0,2,4,8,16,1e5])
res=[]
for col in ("venue_code","track_type","dist","track_condition","fs","race_number","race_grade","yr","mon","mkt勝ち馬の人気帯"):
    g=w.groupby(col,observed=True).d.agg(["size","mean","std"]); g["se"]=g["std"]/np.sqrt(g["size"]); g["z"]=g["mean"]/g.se
    for k,r in g.iterrows():
        if r["size"]>=300: res.append((col,str(k),int(r["size"]),r["mean"],r.z))
r=pd.DataFrame(res,columns=["軸","区分","レース数","モデル-市場(勝ち馬logp)","z"]).sort_values("z")
print("\n【区分別: モデル-市場】z<-2 または z>2 のみ(同時に多数を見ているため、|z|<3は偶然の可能性が高い)")
print(r[r.z.abs()>2].round(4).to_string(index=False)); print("見た区分の数:",len(r))
# 本命が負けた/穴が勝った
w["勝ち馬の市場順位"]=b.assign(rk=b.groupby("race_id").pk_used.rank(ascending=False)).set_index("race_id").rk.reindex(w.index).values if False else np.nan
b["rk_m"]=b.groupby("race_id").pk_used.rank(ascending=False,method="first"); b["rk_o"]=b.groupby("race_id").pm.rank(ascending=False,method="first")
ww=b[b.win]; print("\n勝ち馬の人気順(市場) 1位%.1f%% 2位%.1f%% 3位%.1f%% 4位以下%.1f%% | モデル順位 1位%.1f%% 2位%.1f%% 3位%.1f%% 4位以下%.1f%%"%tuple([ (ww.rk_m==k).mean()*100 for k in (1,2,3)]+[(ww.rk_m>=4).mean()*100]+[(ww.rk_o==k).mean()*100 for k in (1,2,3)]+[(ww.rk_o>=4).mean()*100]))
# モデルが市場より高く見た馬の成績
b["gap"]=b.pm-b.pk_used
for lo,hi in ((-1,-.05),(-.05,-.02),(-.02,.02),(.02,.05),(.05,1)):
    s=b[(b.gap>lo)&(b.gap<=hi)]; print("モデル-市場=(%+.2f,%+.2f] n=%d 市場予測%.3f モデル予測%.3f 実際%.3f"%(lo,hi,len(s),s.pk_used.mean(),s.pm.mean(),s.win.mean()))
