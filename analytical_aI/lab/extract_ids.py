"""raceData の JSON から、騎手・調教師・馬主・上がり3F・最初の角の位置・着順の文字を抜き出す(Mac、約1分)。
使い方: .venv/bin/python analytical_aI/lab/extract_ids.py <出力.pkl>"""
import json, os, sys, pandas as pd
from multiprocessing import Pool
R = "functions/scrape/raceData"
def one(fs):
    out = []
    for f in fs:
        d = json.load(open(os.path.join(R, f), encoding="utf-8"))
        for h in d.get("horses") or []:
            c = h.get("corner_passing") or []; out.append((d["race_id"], h.get("horse_number"), h.get("jockey_id"), h.get("trainer_id"), h.get("owner_id"), h.get("last_3f"), c[0] if c else None))
    return out
if __name__ == "__main__":
    fs = sorted(x for x in os.listdir(R) if x.endswith(".json")); ch = [fs[i:i + 2000] for i in range(0, len(fs), 2000)]
    with Pool(6) as p: r = [x for y in p.imap(one, ch) for x in y]
    d = pd.DataFrame(r, columns=["race_id", "horse_number", "jockey_id", "trainer_id", "owner_id", "last_3f", "c1"])
    for c in ("last_3f", "c1", "horse_number"): d[c] = pd.to_numeric(d[c], errors="coerce").astype("float32")
    for c in ("jockey_id", "trainer_id", "owner_id"): d[c] = d[c].astype("category")
    d.to_pickle(sys.argv[1], compression="gzip"); print(d.shape, d.isna().mean().round(3).to_dict())
