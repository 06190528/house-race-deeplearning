"""没の特徴量の測定(run_bundle_all)の保存済み予測から、上積みがどのレースで出ているかと、参考の回収率を出す。Windowsの work_dnf。
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.report_bundle
予測のハッシュは 20261224 の実行(表 0a8825ae)の値。作り直した場合は compare_*.json を見て書き換える。回収率は選定用の期間なので利益の根拠にしない。
"""
import json,glob,numpy as np,pandas as pd
from analytical_aI.analysis.eval_nar_screen import winner_logp
R='runs/nar_t0/0a8825ae/s100x5'
cj={}
for f in glob.glob(R+'/compare_*.json'):
    j=json.load(open(f)); n=len(j['cand'].split('+')); h=f.split('compare_')[1][:-5].split('_'); cj[h[1]]=(h[0],round(j['mean'],5))
print(cj)
d=pd.read_pickle('data/cache/preprocessed.pkl')['df'][['race_id','dnf','field_size','race_number','horse_career_count','rank']]; d['race_id']=d.race_id.astype(str)
g=d.groupby('race_id').agg(dnf=('dnf','any'),fs=('field_size','first'),rn=('race_number','first'),deb=('horse_career_count',lambda s:(s==0).mean()))
win=d[d['rank']==1].drop_duplicates('race_id').set_index('race_id').horse_career_count
for name,h in (('A2','4d45cc13ad'),('B2','04848a96cf')):
    hb=cj[h][0]; z=[]
    for i in range(4):
        b=pd.read_pickle(f'{R}/{hb}_w{i}.pkl'); c=pd.read_pickle(f'{R}/{h}_w{i}.pkl'); x=(winner_logp(c)-winner_logp(b)).rename('x').to_frame(); x['date']=b.drop_duplicates('race_id').set_index('race_id').date.reindex(x.index)
        w=c[c.win].drop_duplicates('race_id').set_index('race_id'); x['wodds']=w.o_used.reindex(x.index); z.append(x)
    x=pd.concat(z).join(g); x['wcar']=win.reindex(x.index); x=x.dropna(subset=['x'])
    print('==',name,len(x),round(x.x.mean(),5))
    for lab,key in (('中止馬のいるレース',x.dnf),('場',x.index.str[4:6]),('勝ち馬の過去走',pd.cut(x.wcar,[-1,0,3,10,30,9999])),('勝ち馬オッズ',pd.cut(x.wodds,[0,2,5,10,30,1e4])),('頭数',pd.cut(x.fs,[0,7,9,11,20])),('R番号',pd.cut(x.rn,[0,3,6,9,12])),('月',x.date.dt.strftime('%y%m'))):
        t=x.groupby(key,observed=True).x.agg(['size','mean']); print(lab,' '.join(f'{k}:{int(a)}:{b:+.4f}' for k,(a,b) in t.iterrows()))
R='runs/nar_t0/0a8825ae/s{}x5'
rng=np.random.default_rng(5)
for s in (100,200):
    for nm,h in (('基準','900527bb6b'),('A2','4d45cc13ad'),('B2','04848a96cf')):
        d=pd.concat([pd.read_pickle(f'{R.format(s)}/{h}_w{i}.pkl') for i in range(4)]); c=pd.factorize(d.race_id)[0]; k=c.max()+1
        for ev in (1.0,1.1,1.2):
            m=((d.pm*d.o_used)>ev)&(d.pm>0.03); st=m.values*1.0; rt=st*d.o_final.values*d.win.values
            a=np.bincount(c,st,k); b=np.bincount(c,rt,k); ix=rng.integers(0,k,(2000,k)); x=b[ix].sum(1)/a[ix].sum(1)*100
            print(f'seed{s} {nm} EV>{ev} 回収率 {rt.sum()/st.sum()*100:.1f}% 95%CI[{np.quantile(x,.025):.1f},{np.quantile(x,.975):.1f}] 点数{int(st.sum())}')
