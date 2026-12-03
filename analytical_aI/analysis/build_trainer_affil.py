"""結果HTML(raceRawHtmlData, raceRawHtmlData_new)の調教師欄 [東]/[西]/[地] から、調教師ID→所属の表を作る。
出力: data/cache/trainer_affil.json {trainer_id(5桁): '東'|'西'|'地'}(最頻値)。JRAのレースのみ。
使い方: .venv/bin/python3 -m analytical_aI.analysis.build_trainer_affil
"""
import os, re, json, collections
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
R = re.compile(r'\[(東|西|地)\]\s*<a href="/trainer/result/recent/(\d+)/"')
cnt = collections.defaultdict(collections.Counter)
for d in ("raceRawHtmlData", "raceRawHtmlData_new"):
    p = os.path.join(root, "functions", "scrape", d)
    for f in os.listdir(p):
        if not f.endswith(".html") or int(f[4:6]) > 10: continue
        c = open(os.path.join(p, f), encoding="utf-8", errors="ignore").read()
        for a, t in R.findall(c): cnt[t][a] += 1
m = {t: c.most_common(1)[0][0] for t, c in cnt.items()}
multi = sum(1 for c in cnt.values() if len(c) > 1)
json.dump(m, open(os.path.join(root, "data/cache/trainer_affil.json"), "w"), ensure_ascii=False)
print(len(m), "調教師, 複数所属を持つ:", multi, collections.Counter(m.values()))
