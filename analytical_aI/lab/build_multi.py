"""他券種の売れ方(mt)と単勝オッズの軌跡(tj)を、発走5分以上前の時点だけから作る(Windows の work_lab で動かす)。
使い方(Macから): analytical_aI/lab/lab.sh run analytical_aI/lab/build_multi.py <ログ名> <def|build|lin>
  def   投票率の定義の確認(生JSON 1日分で、保存組の 1/オッズ 合計と比べる)
  build 生JSON(..\\functions\\scrape\\keibaoddsRawJsonData_nar の日別ファイル + ..\\_mac_archive の tar.gz)を1回走査し、
        mt.npy / mt_cols.json / tj.npy / tj_cols.json / mt_raw.npz(選んだ時点の生の値)を作る。漏れ検査も出す。
  lin   2023-11-01 より前で当てはめたレース内 softmax の線形モデル(a*lpk + b・列)を、窓0〜3で lpk だけと比べる。
入力の行の並びは labkit.load() の rid, hn。漏れ検査と当てはめは 2025-10-19 より前の行だけを使う。
"""
import os, sys, json, glob, re, time, tarfile, threading
import numpy as np
import labkit as K
R = K.ROOT
DIR = os.path.join(R, "functions", "scrape", "keibaoddsRawJsonData_nar")
TAR = os.path.join(R, "_mac_archive", "functions__scrape__keibaoddsRawJsonData_nar.tar.gz")
TYPES = ["huku", "umaren", "umatan", "wide", "trio", "tierce"]
TJ = ["tj_first", "tj_60", "tj_20", "tj_prev", "tj_std", "tj_rankdiff"]
MT = ["mt_" + t for t in TYPES]
MIN_BEFORE = 5
ODDS_SHARE = ("tanpuku", "huku")   # この2つは time_vote_rates の長さが時刻ラベルと合わない日が多いので、同じ時点の最小オッズから (1/o)/Σ(1/o) で作る(定義は同じ)
CUT = np.datetime64("2025-10-19")


def mins(s):
    m = re.match(r"\s*(\d{1,2}):(\d{2})", s or ""); return int(m.group(1)) * 60 + int(m.group(2)) if m else None


def valid(labs, post, cnt):
    """発走5分以上前の (添字, 何分前) を新しい順で返す。「最終」と時刻でないラベルは除く。時刻が逆転したらそこで打ち切る。"""
    out = []; prev = -1
    for i, l in enumerate(labs):
        m = mins(l)
        if m is None or "最終" in l: continue
        mb = post - m
        if mb < prev: cnt["逆転"] += 1; break
        prev = mb
        if mb >= MIN_BEFORE: out.append((i, mb))
    return out


def num(x):
    try: v = float(x)
    except (TypeError, ValueError): return np.nan
    return v if v > 0 else np.nan


def rank_min(x):
    r = np.full(len(x), np.nan); ok = np.isfinite(x); v = x[ok]; r[ok] = 1 + (v[:, None] > v[None, :]).sum(1); return r


def process(job):
    """1日分 → (rid, 値の行列)。列: hn, v(単勝+6券種), mb(単勝+6), o, tj 6列"""
    b = job if isinstance(job, bytes) else open(job, "rb").read()
    cnt = dict(files=1, bad=0, races=0, noseries=0, 逆転=0, lenmis=0); rids = []; rows = []
    try: d = json.loads(b)
    except ValueError: cnt["bad"] = 1; return rids, np.empty((0, 22)), cnt
    for r in (d.get("nar_info") or {}).get("race_info") or []:
        rid = (r.get("link_info") or {}).get("netkeiba"); post = mins((r.get("race_info") or {}).get("race_time"))
        tl = (r.get("odds_info") or {}).get("time_odds_times") or {}
        if not rid or post is None or not tl.get("tanpuku"): cnt["noseries"] += 1; continue
        V = {t: valid(tl.get(t) or [], post, cnt) for t in ["tanpuku"] + TYPES}
        tv = V["tanpuku"]
        if not tv: cnt["noseries"] += 1; continue
        cnt["races"] += 1
        hs = [(int(k), h) for k, h in (r.get("horse_info") or {}).items() if str(k).isdigit()]
        n = len(hs); A = np.full((n, 22), np.nan); F = np.full(n, np.nan); N = np.full(n, np.nan)
        for j, t in enumerate(["tanpuku"] + TYPES):
            if t not in ODDS_SHARE or not V[t]: continue
            i = V[t][0][0]; od = np.full(n, np.nan); vv = np.full(n, np.nan)
            for a, (hn, h) in enumerate(hs):
                m = (h.get("time_min_odds") or {}).get(t) or []; w = (h.get("time_vote_rates") or {}).get(t) or []
                if len(m) == len(tl[t]): od[a] = num(m[i])
                if len(w) == len(tl[t]): vv[a] = num(w[i])
            if not np.isfinite(od).any(): continue
            sh = (1 / od) / np.nansum(1 / od); A[:, 1 + j] = sh; ok = np.isfinite(sh) & np.isfinite(vv)
            if ok.any():
                e = np.abs(np.log(vv[ok] / sh[ok])); cnt["cmp_" + t] = cnt.get("cmp_" + t, 0) + int(ok.sum()); cnt["over05_" + t] = cnt.get("over05_" + t, 0) + int((e > .05).sum())
        for a, (hn, h) in enumerate(hs):
            A[a, 0] = hn
            vr = h.get("time_vote_rates") or {}
            for j, t in enumerate(["tanpuku"] + TYPES):
                if not V[t]: continue
                i, mb = V[t][0]; s = vr.get(t) or []; A[a, 8 + j] = mb
                if t in ODDS_SHARE: continue
                if len(s) != len(tl[t]): cnt["lenmis"] += bool(s); continue
                A[a, 1 + j] = num(s[i])
            s = (h.get("time_min_odds") or {}).get("tanpuku") or []
            if len(s) != len(tl["tanpuku"]): cnt["lenmis"] += bool(s); continue
            old = [(num(s[i]), mb) for i, mb in tv[::-1]]; old = [(o, mb) for o, mb in old if np.isfinite(o)]
            o = num(s[tv[0][0]])
            if not np.isfinite(o): continue
            x = np.log([p[0] for p in old]); lo = np.log(o)
            A[a, 15] = o; A[a, 16] = lo - x[0]; F[a] = old[0][0]; N[a] = o
            for c, th in ((17, 60), (18, 20)):
                e = [q for q, mb in old if mb >= th]
                if e: A[a, c] = lo - np.log(e[-1])
            if len(old) >= 2: A[a, 19] = lo - x[-2]
            if len(old) >= 3: A[a, 20] = np.std(np.diff(x))
        A[:, 21] = rank_min(F) - rank_min(N)
        rids += [str(rid)] * n; rows.append(A)
    return rids, (np.concatenate(rows) if rows else np.empty((0, 22))), cnt


def jobs(sem):
    for p in sorted(glob.glob(os.path.join(DIR, "*.json"))): sem.acquire(); yield p
    with tarfile.open(TAR, "r|gz") as tf:
        for m in tf:
            if m.name.endswith(".json") and not os.path.basename(m.name).startswith("."):
                b = tf.extractfile(m).read(); sem.acquire(); yield b


def within(x, race):
    """有限値だけのレース内平均を引く(欠けは NaN のまま)"""
    ok = np.isfinite(x); r = race - race.min(); s = np.bincount(r, np.where(ok, x, 0)); n = np.bincount(r, ok); return x - (s / np.maximum(n, 1))[r]


def build():
    from multiprocessing import Pool
    t0 = time.time(); D = K.load(); key = {(r, int(h)): i for i, (r, h) in enumerate(zip(D.rid, D.hn))}; assert len(key) == len(D.rid)
    A = np.full((len(D.rid), 22), np.nan); got = np.zeros(len(D.rid), bool); tot = {}; dup = 0
    sem = threading.Semaphore(6)
    with Pool(2) as pool:
        for k, (rids, M, cnt) in enumerate(pool.imap_unordered(process, jobs(sem))):
            sem.release()
            for c, v in cnt.items(): tot[c] = tot.get(c, 0) + v
            for a, rid in enumerate(rids):
                i = key.get((rid, int(M[a, 0])))
                if i is None: continue
                if got[i]: dup += 1; continue
                got[i] = True; A[i] = M[a]
            if k % 300 == 0: print(k, round(time.time() - t0), "s", flush=True)
    print("走査", tot, "重複行", dup)
    v = A[:, 1:8]; o = A[:, 15]
    with np.errstate(all="ignore"): mt = np.log(v[:, 1:] / v[:, :1]).astype("float32")
    tj = A[:, 16:22].astype("float32")
    assert len(mt) == len(tj) == len(D.X)
    np.save("mt.npy", mt); np.save("tj.npy", tj); json.dump(MT, open("mt_cols.json", "w")); json.dump(TJ, open("tj_cols.json", "w"))
    np.savez_compressed("mt_raw.npz", v=v.astype("float32"), mb=A[:, 8:15].astype("float32"), o=o.astype("float32"))
    yr = D.date.astype("datetime64[Y]").astype(int) + 1970
    print("行", len(D.rid), "JSONと結合", round(float(got.mean()), 4), "秒", round(time.time() - t0))
    print("年別の被覆率(窓4・5の行は列の有無だけを数える)")
    for y in np.unique(yr):
        s = yr == y; print(" ", y, "n", int(s.sum()), {c: round(float(np.isfinite(mt[s, j]).mean()), 3) for j, c in enumerate(MT)}, {c: round(float(np.isfinite(tj[s, j]).mean()), 3) for j, c in enumerate(TJ)})
    pre = D.date < CUT
    s = pre & np.isfinite(o); eq = np.isclose(o[s], D.odds[s], rtol=1e-5)
    print("漏れ検査: 単勝の値 = D.odds の割合", round(float(eq.mean()), 5), "n", int(s.sum()), "年別", {int(y): round(float(eq[yr[s] == y].mean()), 4) for y in np.unique(yr[s])})
    mb = A[:, 8:15]
    print("何分前(単勝+6券種) 中央値", np.round(np.nanmedian(mb[pre], 0), 1).tolist(), "最小", np.nanmin(mb[pre], 0).tolist(), "90%点", np.round(np.nanquantile(mb[pre], .9, axis=0), 1).tolist())
    z = (D.lpf - D.lpk)[pre]; race = D.race[pre]
    for nm, X in zip(MT + TJ, list(mt[pre].T) + list(tj[pre].T)):
        ok = np.isfinite(X) & np.isfinite(z); a = within(np.where(ok, X, np.nan).astype(float), race)[ok]; b = within(np.where(ok, z, np.nan), race)[ok]
        print(f"  相関 {nm} 対 lpf-lpk: {np.corrcoef(a, b)[0, 1]:+.3f}  平均 {np.mean(X[ok]):+.3f} sd {np.std(X[ok]):.3f}")


def lin():
    from scipy.optimize import minimize
    D = K.load(); C = np.c_[np.load("mt.npy"), np.load("tj.npy")].astype(float); tr = np.flatnonzero(D.date < np.datetime64("2023-11-01"))
    Z = np.c_[D.lpk, np.nan_to_num(np.stack([within(C[:, j], D.race) for j in range(C.shape[1])], 1))]
    r = D.race[tr]; n = np.bincount(r, D.y[tr]); tr = tr[n[r] == 1]; _, r = np.unique(D.race[tr], return_inverse=True); y = D.y[tr].astype(float)
    sd = Z[tr].std(0); sd[sd == 0] = 1; Z = Z / sd; nr = r.max() + 1

    def fit(cols):
        X = Z[tr][:, cols]

        def f(w):
            p = K.softmax(X @ w, r); return -np.log(np.clip(p[y > 0], 1e-300, None)).sum() / nr, X.T @ (p - y) / nr
        w0 = np.zeros(len(cols)); w0[0] = sd[0]
        res = minimize(f, w0, jac=True, method="L-BFGS-B", options=dict(maxiter=2000, ftol=1e-13, gtol=1e-8)); return res

    base = fit([0]); names = MT + TJ; m = len(MT)
    print("学習レース", nr, "lpkのみ a", round(float(base.x[0] / sd[0]), 4), "nll", round(float(base.fun), 5))
    for tag, cols in (("mt", list(range(1, 1 + m))), ("tj", list(range(1 + m, 1 + len(names)))), ("mt+tj", list(range(1, 1 + len(names))))):
        res = fit([0] + cols); zs = []
        for i in range(4):
            _, te = K.window(D, i); rr = D.race[te] - D.race[te].min()
            p = K.softmax(Z[te][:, [0] + cols] @ res.x, rr); q = K.softmax(Z[te][:, [0]] @ base.x, rr); zs.append(K.diff(D, i, p, q))
        x = np.concatenate(zs); b = K._boot(x)
        print(f"線形 {tag}: 平均差 {x.mean():+.5f} 99%区間 [{np.quantile(b, .005):+.5f}, {np.quantile(b, .995):+.5f}] レース {len(x)} 窓別 {[round(float(a.mean()), 5) for a in zs]} 学習nll {res.fun:.5f} {res.message}")
        print("   a", round(float(res.x[0] / sd[0]), 4), "b(標準化)", {names[c - 1]: round(float(w), 4) for c, w in zip(cols, res.x[1:])})


def definition():
    d = json.load(open(sorted(glob.glob(os.path.join(DIR, "*.json")))[300], "rb"))
    res = {}
    for r in d["nar_info"]["race_info"]:
        oi = r.get("odds_info") or {}; hi = r.get("horse_info") or {}; post = mins(r["race_info"].get("race_time"))
        for t in ["tanpuku"] + TYPES:
            tp = (oi.get("time_pops") or {}).get(t); labs = (oi.get("time_odds_times") or {}).get(t)
            if not tp or not labs: continue
            v = valid(labs, post, {"逆転": 0})
            if not v: continue
            i = v[0][0]; combos = tp[i]; s = {h: 0.0 for h in hi}; mn = {h: np.inf for h in hi}
            for k, od in combos.items():
                od = num(od)
                if not np.isfinite(od): continue
                for h in set(k.split("-")):
                    if h in s: s[h] += 1 / od; mn[h] = min(mn[h], od)
            tot = sum(s.values())
            a = np.array([num(hi[h]["time_vote_rates"][t][i]) for h in hi]); b = np.array([s[h] / tot for h in hi]); o = np.array([num(hi[h]["time_min_odds"][t][i]) for h in hi]); o2 = np.array([mn[h] for h in hi])
            ok = np.isfinite(a)
            q = res.setdefault(t, dict(err=[], rel=[], mino=[], zero=[], ncomb=[], sum=[]))
            q["err"] += list(np.abs(a[ok] - b[ok])); q["rel"] += list(np.abs(np.log(a[ok] / np.maximum(b[ok], 1e-9)))); q["mino"] += list(np.isclose(o[ok], o2[ok])); q["zero"] += [float((~ok).mean())]; q["ncomb"].append(len(combos)); q["sum"].append(np.nansum(a))
    for t, q in res.items():
        print(t, "保存組 中央", np.median(q["ncomb"]), "投票率の全馬合計", round(float(np.mean(q["sum"])), 4), "|実値-再現| 中央", round(float(np.median(q["err"])), 5), "|log比| 中央/90%", np.round(np.quantile(q["rel"], [.5, .9]), 4).tolist(), "min_odds一致", round(float(np.mean(q["mino"])), 3), "欠け/0の割合", round(float(np.mean(q["zero"])), 4))


if __name__ == "__main__":
    {"build": build, "lin": lin, "def": definition}[sys.argv[1]]()
