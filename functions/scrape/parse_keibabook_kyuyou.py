"""競馬ブックの馬ページ(db/uma)から、出走の行と「休養の行」(休養期間・理由・仕上がり)を順番どおりに抜き出す。

使い方(Windows。データのある側で動かす。約40秒):
  C:/Users/meisn/AppData/Local/Programs/Python/Python312/python.exe parse_keibabook_kyuyou.py
入力: functions/scrape/keibabookRawHtmlData/(index.jsonl と pages/)
出力: work_survey/kb_kyuyou.jsonl.gz  1行=1頭 [kb_horse_id, 馬名, 生年, 取得日, events]
  events は時系列。["K", 休養の文] または ["R", 年月日, 競馬場, 馬場, 空欄, レース名, 頭数, ゲート, 人気, 着順]
注意:
- 休養の行は「休み明けのレースの行」の直前に付く。そのレースの発走前に公開されていたかは未確認。
  使ってよいのは、次走以降(前走の休み明けの記録)だけ。
- ページがある馬は、後の出走が多い馬に偏る(取得の順の影響)。ページの有無を特徴量にしない。
"""
import sys,json,os,re,html,collections,gzip,time
from multiprocessing import Pool
R="C:/Users/meisn/mac-storage/house-race-deeplearning"; s=R+"/functions/scrape/keibabookRawHtmlData/"
def clean(x): return re.sub(r"\s+"," ",html.unescape(re.sub(r"<[^>]+>"," ",x))).strip()
def one(a):
    url,f,fetched=a
    q=s+"pages/"+f
    if not os.path.exists(q): q=s+f
    try: h=open(q,"rb").read().decode("utf-8","replace")
    except OSError: return None
    t=re.search(r"<title>\s*(.*?)\s*[(（](\d{4})[)）]",h,re.S)
    hid=re.search(r"/db/uma/(\d+)",url).group(1)
    ev=[]
    for tr in re.finditer(r'<tr class="kanzendata_(race|kyuyou)"[^>]*>(.*?)</tr>',h,re.S):
        k,b=tr.group(1),tr.group(2)
        if k=="kyuyou": ev.append(("K",clean(b)))
        else:
            td=[clean(x) for x in re.findall(r"<td[^>]*>(.*?)</td>",b,re.S)]
            ev.append(["R"]+td[:9])
    return (hid,t.group(1).strip() if t else "",t.group(2) if t else "",fetched[:10],ev)
if __name__=="__main__":
    t0=time.time(); best={}
    for l in open(s+"index.jsonl",encoding="utf-8"):
        try: r=json.loads(l)
        except Exception: continue
        u=r.get("url","")
        m=re.search(r"/db/uma/(\d+)(/crireki|/seiseki)?$",u)
        if m and r.get("status")==200 and r.get("file"):
            old=best.get(m.group(1))
            if not old or r["fetched_at"]>old[2]: best[m.group(1)]=(u,r["file"],r["fetched_at"])
    out=gzip.open(R+"/work_survey/kb_kyuyou.jsonl.gz","wt",encoding="utf-8"); n=0
    with Pool(4) as p:
        for x in p.imap_unordered(one,best.values(),chunksize=50):
            if x: out.write(json.dumps(x,ensure_ascii=False)+"\n"); n+=1
    out.close(); print(len(best),n,time.time()-t0)
