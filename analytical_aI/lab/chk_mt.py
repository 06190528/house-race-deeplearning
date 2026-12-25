"""生データの3日分で、券種の投票率が「最終」と5分前で同じ値になる割合を券種ごとに出す(単勝の最小オッズと比較)"""
import json, glob, numpy as np, build_multi as B
import itertools
fs = sorted(glob.glob(B.DIR + "/*.json"))
if not fs:
    import tarfile; fs = []
def iterj():
    if fs:
        for p in fs[-3:]: yield json.load(open(p, encoding="utf-8"))
    else:
        import tarfile
        with tarfile.open(B.TAR, "r|gz") as tf:
            n = 0
            for m in tf:
                if m.name.endswith(".json") and not m.name.split("/")[-1].startswith("."):
                    yield json.loads(tf.extractfile(m).read()); n += 1
                    if n == 3: return
S = {}; cnt = {"逆転": 0}
for d in iterj():
    for r in d["nar_info"]["race_info"]:
        post = B.mins(r["race_info"].get("race_time")); tl = r["odds_info"].get("time_odds_times") or {}
        if post is None: continue
        for t in ["tanpuku"] + B.TYPES:
            labs = tl.get(t) or []; V = B.valid(labs, post, cnt)
            if not V or "最終" not in labs[0]: continue
            i = V[0][0]; key = "time_min_odds" if t == "tanpuku" else "time_vote_rates"
            for h in r["horse_info"].values():
                s = (h.get(key) or {}).get(t) or []
                if len(s) == len(labs): a = S.setdefault(t, [0, 0, 0]); a[0] += 1; a[1] += s[i] == s[0]; a[2] += len(labs)
for t, (n, same, L) in S.items(): print(t, "n", n, "5分前==最終", round(same / n, 3), "ラベル数", round(L / n, 1))
print("例", [(t, (tl.get(t) or [])[:5]) for t in ("tanpuku", "umaren", "trio")])
