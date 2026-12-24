"""競走中止・失格の馬を含む束と評価用の表を作る(次の版の入力)。Windowsの作業フォルダ work_dnf で実行する。
使い方: ..\\.venv-win\\Scripts\\python.exe -m analytical_aI.analysis.build_dnf_tables [開始の段]   段: copy rk f o c5 ma table odds mr
前提: ①work_jra で python -m analytical_aI.data.keep_dnf を実行済み ②work_dnf に analytical_aI のコピー、data/(race_dates・race_grades・race_course_jra・keibaodds_timeseries_nar.json)、
      functions/scrape/(pedigree系と racedata へのジャンクション)、data/cache。 ③house-race-deeplearning/data/cache/mrhh_pre.json
出力: work_dnf/data/cache/ の preprocessed.pkl・extra_{F,O,M,A,R2,T2,MR,HH}.pkl・nar_t0.pkl(距離の補完込みなので nar_t0f.pkl も同じ内容)。従来の data/cache は変えない。
"""
import os, sys, shutil, subprocess, time
os.environ['PYTHONUTF8']='1'; C='data/cache'
def sh(*a):
    t=time.time(); print('>>',' '.join(a),flush=True)
    subprocess.run([sys.executable,'-u','-W','ignore',*a],check=True); print('<< %.0fs'%(time.time()-t),flush=True)
M='analytical_aI.analysis.'
MA="""
import pandas as pd, os
from analytical_aI.analysis import build_extra_jra_c5 as C5
for k,names in (('R2',['R2']),('T2',['T2']),('MA',['M','A'])):
    p=C5.job((k,False,None))[1]; o=pd.read_pickle(p)
    for n in names: o[C5.KEY+C5.SETS[n]].to_pickle(os.path.join(C5.C,f'extra_{n}.pkl'))
    os.remove(p)
"""
def copy():
    import pandas as pd, pickle
    d=pd.read_pickle('../work_jra/data/cache/preprocessed_dnf.pkl')['df']
    bad=d['corner_passing'].map(lambda x: not isinstance(x,list)); print('通過順がリストでない行: 中止',int((bad&d['dnf']).sum()),'それ以外',int((bad&~d['dnf']).sum()),flush=True)
    d.loc[bad,'corner_passing']=pd.Series([[] for _ in range(int(bad.sum()))],index=d.index[bad],dtype=object)
    pickle.dump({'df':d},open(C+'/preprocessed.pkl','wb'),protocol=5); shutil.copy('../data/cache/mrhh_pre.json',C)
steps=[('copy',copy),
 ('rk',lambda:sh('-m',M+'build_extra_rk','--slim')),('f',lambda:sh('-m',M+'build_extra_f')),('o',lambda:sh('-m',M+'build_extra_o')),
 ('c5',lambda:sh('-m',M+'build_extra_jra_c5','--slim')),('ma',lambda:sh('-c',MA)),('table',lambda:(sh('-m',M+'eval_nar_t0','build'),shutil.copy(C+'/nar_t0.pkl',C+'/nar_t0f.pkl'),shutil.copy(C+'/nar_t0.json',C+'/nar_t0f.json'))),
 ('odds',lambda:sh('-m',M+'extract_final_odds',C+'/final_odds.pkl')),('mr',lambda:sh('-m',M+'build_extra_mrhh','--build'))]
names=[n for n,_ in steps]; start=names.index(sys.argv[1]) if len(sys.argv)>1 else 0
for n,f in steps[start:]: print('==',n,flush=True); f()
print('ALLDONE',flush=True)
