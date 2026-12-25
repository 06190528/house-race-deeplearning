"""全券種の直近の資金の動き(発走5分以上前だけ)。python build_lt.py → lt.npy
券種ごとに: log(5分前の投票率 / それまでの平均)、log(5分前 / 20分以上前)。枠連・枠単は水準 log(投票率/単勝)も。"""
import json, numpy as np, pandas as pd
from multiprocessing import Pool
import threading
import labkit as K, build_multi as B

TY = ["tanpuku", "huku", "umaren", "umatan", "wide", "trio", "tierce"]
W = ["wakuren", "wakuhuku"]
NC = 2 * len(TY) + len(W)


def series(h, t, L):
    """時刻ラベルと同じ長さの投票率の列(単複は最小オッズの逆数=後でレース内で割合にする)"""
    if t in B.ODDS_SHARE:
        s = (h.get("time_min_odds") or {}).get(t) or []
        return 1 / np.array([B.num(v) for v in s]) if len(s) == L else None
    s = (h.get("time_vote_rates") or {}).get(t) or []
    return np.array([B.num(v) for v in s]) if len(s) == L else None


def process(job):
    b = job if isinstance(job, bytes) else open(job, "rb").read()
    rids, rows = [], []
    try: d = json.loads(b)
    except ValueError: return rids, np.empty((0, 1 + NC))
    for r in (d.get("nar_info") or {}).get("race_info") or []:
        rid = (r.get("link_info") or {}).get("netkeiba"); post = B.mins((r.get("race_info") or {}).get("race_time"))
        tl = (r.get("odds_info") or {}).get("time_odds_times") or {}
        hs = [(int(k), h) for k, h in (r.get("horse_info") or {}).items() if str(k).isdigit()]
        if not rid or post is None or not hs: continue
        n = len(hs); A = np.full((n, 1 + NC), np.nan); A[:, 0] = [hn for hn, _ in hs]; now_tan = None
        cnt = {"逆転": 0}
        for j, t in enumerate(TY + W):
            labs = tl.get(t) or []; V = B.valid(labs, post, cnt)
            if not V: continue
            S = np.full((n, len(labs)), np.nan)
            for a, (_, h) in enumerate(hs):
                s = series(h, t, len(labs))
                if s is not None: S[a] = s
            idx = [i for i, _ in V]; S = S[:, idx]; mb = np.array([m for _, m in V])
            if t in B.ODDS_SHARE:
                tot = np.nansum(S, 0); S = S / np.where(tot > 0, tot, np.nan)
            now = S[:, 0]
            if t == "tanpuku": now_tan = now
            if t in W:
                if now_tan is not None: A[:, 1 + 2 * len(TY) + W.index(t)] = np.log(now / now_tan)
                continue
            m = np.isfinite(S); mean = np.where(m, S, 0).sum(1) / np.where(m.sum(1) > 0, m.sum(1), np.nan)
            A[:, 1 + 2 * j] = np.log(now / mean)
            old = np.flatnonzero(mb >= 20)
            if len(old): A[:, 2 + 2 * j] = np.log(now / S[:, old[0]])
        rids += [str(rid)] * n; rows.append(A)
    return rids, (np.concatenate(rows) if rows else np.empty((0, 1 + NC)))


if __name__ == "__main__":
    sem = threading.Semaphore(8); R, A = [], []
    with Pool(3) as p:
        for r, a in p.imap(process, B.jobs(sem)):
            sem.release(); R += r; A.append(a)
    A = np.concatenate(A); df = pd.DataFrame(A[:, 1:])
    df.index = pd.MultiIndex.from_arrays([R, A[:, 0].astype(int)]); df = df[~df.index.duplicated()]
    D = K.load(); F = df.reindex(pd.MultiIndex.from_arrays([D.rid.astype(str), D.hn])).values.astype("float32"); F[~np.isfinite(F)] = np.nan
    np.save("lt.npy", F); print("lt", F.shape, "有限率", np.isfinite(F).mean(0).round(2).tolist())
