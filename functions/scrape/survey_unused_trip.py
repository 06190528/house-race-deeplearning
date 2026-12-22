"""NARの全馬コーナー通過順(raceData の race_info.corner_positions)の記法と被覆を年別に数える(読み取り専用。着順・払戻は見ない)。

使い方(プロジェクトルート): python3 functions/scrape/survey_unused_trip.py
引数: [raceの JSON ディレクトリ] 省略時 functions/scrape/raceData(穴埋め分は raceJson_new5 を指定)。
出力: 年別の レース数 / 通過順あり / 並走の括弧あり / 間隔記号(- =)あり、
  括弧内の並びで「先に書かれた馬の馬番が小さい」ペアの割合(内→外の順なら50%超になるはず)、
  直近の前走に通過順がある出走の割合。
"""
import json, os, re, sys
from collections import Counter, defaultdict

NAR = {"30", "35", "36", "42", "43", "44", "45", "46", "47", "48", "50", "51", "54", "55"}
c = defaultdict(Counter)
v_ = defaultdict(Counter)  # (場コード, 2026-04の前後)
last = {}
D = sys.argv[1] if len(sys.argv) > 1 else "functions/scrape/raceData"
ids = [e.name[:-5] for e in os.scandir(D) if e.name.endswith(".json") and e.name[4:6] in NAR]
for rid in sorted(ids, key=lambda r: (r[:4], r[6:10], r)):  # 年・MMDD順
    with open(f"{D}/{rid}.json", encoding="utf-8") as f:
        d = json.load(f)
    y = rid[:4]
    x = c[y]
    cp = d["race_info"].get("corner_positions") or {}
    s = [v for v in cp.values() if v]
    x["races"] += 1
    groups = [g.split(",") for t in s for g in re.findall(r"\(([\d,]+)\)", t)]
    z = v_[(rid[4:6], "new" if (y, rid[6:10]) >= ("2026", "0401") else "old")]
    z["races"] += 1
    z["paren"] += bool(groups)
    z["groups"] += len(groups)
    z["members"] += sum(len(g) for g in groups)
    z["slots"] += len(s) * len(d["horses"])
    x["has"] += bool(s)
    x["paren"] += any("(" in v for v in s)
    x["gap"] += any("-" in v or "=" in v for v in s)
    for v in s:
        for g in re.findall(r"\(([\d,]+)\)", v):
            n = [int(a) for a in g.split(",") if a]
            for i in range(len(n)):
                for j in range(i + 1, len(n)):
                    x["pairs"] += 1
                    x["asc"] += n[i] < n[j]
    for h in d["horses"]:
        k = h.get("horse_id")
        x["rows"] += 1
        x["prev_has"] += last.get(k, False)
        last[k] = bool(s)
print("year races has% paren% gap% asc% prevrun_has%")
for y, x in sorted(c.items()):
    n = x["races"]
    print(y, n, *(round(100 * x[k] / n) for k in ("has", "paren", "gap")),
          round(100 * x["asc"] / max(1, x["pairs"]), 1), round(100 * x["prev_has"] / x["rows"]))
print("venue period races paren% 括弧内の馬の割合% 括弧の平均頭数")
for (v, p), z in sorted(v_.items()):
    print(v, p, z["races"], round(100 * z["paren"] / z["races"]), round(100 * z["members"] / max(1, z["slots"])), round(z["members"] / max(1, z["groups"]), 2))
