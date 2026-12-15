"""前走の出遅れ代理(初角位置のずれ pv1) × 市場残差(NAR)。事前登録は memos/prereg_start_delay_nar.md。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_start_delay_nar   (入力 data/cache/eval_pred_with_features.pkl と全期間df。数分)
p1=corner_passing先頭/頭数。base=その馬の当該レース以前の直近3走p1平均(2走未満は欠損)。V1=p1-base。pv1=前走のV1。5分位のQ1・Q5を検定。
"""
import numpy as np, pandas as pd
from analytical_aI.data.loader import load_and_preprocess_data
from analytical_aI.config.index import DATA_PATH
df,_=load_and_preprocess_data(str(DATA_PATH)); df["race_id"]=df.race_id.astype(str)
df=df.sort_values(["date","race_id","horse_number"],kind="stable").reset_index(drop=True)
fs=df.field_size.clip(lower=1)
df["p1"]=df.corner_passing.map(lambda c:c[0] if isinstance(c,list) and len(c)>0 else np.nan)/fs
df["clen"]=df.corner_passing.map(lambda c:len(c) if isinstance(c,list) else 0)
g=df.groupby("horse_id")
# 当該レースを含めない直近3走の平均(欠損は無視、有効2走未満は欠損)
past=g.p1.shift(1)
cols=[g.p1.shift(k) for k in (1,2,3)]
M=pd.concat(cols,axis=1); df["base"]=M.mean(axis=1).where(M.notna().sum(axis=1)>=2)
df["v1"]=df.p1-df.base
g=df.groupby("horse_id"); df["pv1"]=g.v1.shift(1); df["pclen"]=g.clen.shift(1)
f=df[["race_id","horse_number","pv1","pclen"]].copy(); f["horse_number"]=f.horse_number.astype(int)
d=pd.read_pickle("data/cache/eval_pred_with_features.pkl"); d["race_id"]=d.race_id.astype(str); d["horse_number"]=d.horse_number.astype(int)
n0=len(d); d=d.merge(f,on=["race_id","horse_number"],how="left"); assert len(d)==n0
d["w"]=np.repeat(np.arange(4),[len(pd.read_pickle(f"runs/nar_O_s100/base_w{i}.pkl")) for i in range(4)])
d["pn"]=d.pk/d.groupby("race_id").pk.transform("sum"); d["pmn"]=d.pm/d.groupby("race_id").pm.transform("sum")
H=(-(d.pn*np.log(d.pn.clip(1e-9)))).groupby(d.race_id).sum(); d["Hq"]=d.race_id.map(pd.qcut(H,3,labels=["低","中","高"]))
d["roi"]=d.win*d.odds_pre
print("評価行 %d頭、pv1あり %d頭(%.1f%%)"%(len(d),d.pv1.notna().sum(),d.pv1.notna().mean()*100))
def ratio(g,col):
    p=g[col]; e=p.sum(); return g.win.sum()/e, np.sqrt((p*(1-p)).sum())/e
def cs(g):
    rm,sm=ratio(g,"pn"); rd,sd=ratio(g,"pmn")
    ws=[g[g.w==w].win.sum()/g[g.w==w].pn.sum() if (g.w==w).any() else np.nan for w in range(4)]
    return dict(頭数=len(g),比_市場=rm,SE_市場=sm,比_モデル=rd,SE_モデル=sd,単勝ROI=g.roi.mean(),窓別=" ".join(f"{x:.2f}" for x in ws),ws=ws)
x=d.dropna(subset=["pv1"]).copy(); x["q"]=pd.qcut(x.pv1.rank(method="first"),5,labels=["Q1","Q2","Q3","Q4","Q5"])
rows=[]
for q,g in x.groupby("q",observed=True):
    r=cs(g); r["分位"]=q; r["平均"]=g.pv1.mean(); rows.append(r)
print("\n【pv1 5分位】(Q5=前走で初角が普段より後ろ=出遅れ側)")
print(pd.DataFrame(rows).drop(columns="ws")[["分位","平均","頭数","比_市場","SE_市場","比_モデル","SE_モデル","単勝ROI","窓別"]].round(3).to_string(index=False))
for r in rows:
    if r["分位"] in ("Q1","Q5"):
        zm=(r["比_市場"]-1)/r["SE_市場"]; zd=(r["比_モデル"]-1)/r["SE_モデル"]; side=np.sign(zm)
        c=sum((w-1)*side>0 for w in r["ws"]); ok=abs(zm)>=2.5 and c>=3 and np.sign(zd)==side and abs(zd)>=2.0
        print(f"  {r['分位']}: (a)市場比 z={zm:+.2f} (b)同じ側の窓 {c}/4 (c)モデル比 z={zd:+.2f} → {'候補' if ok else '根拠なし'}  [MDE(z=2.5)=±{2.5*r['SE_市場']*100:.1f}%]")
print("\n二次(記述)")
t=x[x.pv1>=x.pv1.quantile(0.9)]; r=cs(t); print(f" (1)上位10%: 頭数{r['頭数']} 比_市場 {r['比_市場']:.3f}(SE {r['SE_市場']:.3f}, z={(r['比_市場']-1)/r['SE_市場']:+.2f}) 比_モデル {r['比_モデル']:.3f} 窓別 {r['窓別']}")
for h in ["低","中","高"]:
    for q in ("Q1","Q5"):
        r=cs(x[(x.Hq==h)&(x.q==q)]); print(f" (2)混戦度{h} {q}: 頭数{r['頭数']} 比_市場 {r['比_市場']:.3f}(z={(r['比_市場']-1)/r['SE_市場']:+.2f}, 閾値2.8) 比_モデル {r['比_モデル']:.3f} 窓別 {r['窓別']}")
for nm,m in [("前走の記録コーナー数3以上",x.pclen>=3),("前走の記録コーナー数2以下",x.pclen<=2)]:
    for q in ("Q1","Q5"):
        r=cs(x[m&(x.q==q)]); print(f" (3){nm} {q}: 頭数{r['頭数']} 比_市場 {r['比_市場']:.3f}(z={(r['比_市場']-1)/r['SE_市場']:+.2f}) 比_モデル {r['比_モデル']:.3f}")
