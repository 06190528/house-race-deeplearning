"""発走前に保存した keibaodds の値(keibaoddsLiveData)から mt 6列を作る(学習と同じ build_multi.process を通す)。Windows の work_lab で動かす。
使い方: python mt_live.py <YYYYMMDD>          → mt_live_<日付>.npz (rid, hn, mt, mb=使った時点が発走の何分前か)
        python mt_live.py <YYYYMMDD> check    後の版(確定済みレース)を取り直し、同じ作り方の mt と比べる
各レースは発走3分前の保存(k3)を使い、無ければ k5、k8。
"""
import glob, gzip, json, os, sys, time
import numpy as np
import labkit as K, build_multi as B

SCR = os.path.join(K.ROOT, "functions", "scrape"); SNAP = os.path.join(SCR, "keibaoddsLiveData")


def mt_of(race):
    """1レース → {馬番: (mt 6列, 分前 6列)}"""
    rids, A, _ = B.process(json.dumps({"nar_info": {"race_info": [race]}}, ensure_ascii=False).encode())
    with np.errstate(all="ignore"):
        v = A[:, 1:8]; mt = np.log(v[:, 1:] / v[:, :1])
    mt[~np.isfinite(mt)] = np.nan
    return {int(h): (m.astype("float32"), b) for h, m, b in zip(A[:, 0], mt, A[:, 9:15])} if rids else {}


def load(date):
    best = {}
    for slot in ("8", "5", "3"):   # 後のもので上書き
        for f in glob.glob(os.path.join(SNAP, date, f"*_k{slot}.json.gz")):
            j = json.load(gzip.open(f, "rt", encoding="utf-8")); best[j["meta"]["race_id"]] = j["race"]
    return best


if __name__ == "__main__":
    date = sys.argv[1]; snaps = load(date); rid, hn, mt, mb = [], [], [], []
    for r, race in sorted(snaps.items()):
        for h, (m, b) in sorted(mt_of(race).items()):
            rid.append(r); hn.append(h); mt.append(m); mb.append(b)
    mt, mb = np.array(mt, "float32"), np.array(mb, "float32"); np.savez(f"mt_live_{date}.npz", rid=np.array(rid), hn=np.array(hn), mt=mt, mb=mb)
    print(f"レース {len(snaps)} 行 {len(hn)} 有限率 {np.isfinite(mt).mean(0).round(2).tolist()} 使った時点(分前)の中央値 {np.nanmedian(mb, 0).tolist()}")
    if len(sys.argv) > 2:
        sys.path.insert(0, SCR); import capture_keibaodds_nar as C
        later, page = {}, 0
        while page < 40:
            page += 1; ri = ((C.get(date, page).get("nar_info") or {}).get("race_info")) or []
            if not ri: break
            for r in ri: later[r["link_info"]["netkeiba"]] = r
            time.sleep(2)
        n = same = both = 0; diff = []; nr = 0; bad = set()
        for r, race in snaps.items():
            L = later.get(r)
            if L is None or "最終" not in (((L["odds_info"].get("time_odds_times") or {}).get("tanpuku") or [""])[0]): continue
            nr += 1; a, b = mt_of(race), mt_of(L)
            for h in a:
                x, y = a[h][0], b.get(h, (np.full(6, np.nan),))[0]
                ok = np.isfinite(x) & np.isfinite(y); n += 6; both += int(ok.sum()); d = np.abs(x[ok] - y[ok]); diff += d.tolist(); same += int((d < 1e-6).sum()) + int((~np.isfinite(x) & ~np.isfinite(y)).sum())
                if (d > .01).any() or (np.isfinite(x) != np.isfinite(y)).any(): bad.add(r)
        d = np.array(diff)
        print(f"確定済み {nr}レース 値 {n} 一致 {same / max(n, 1):.2%} 両方ある値の差: 中央値 {np.median(d):.4f} 99% {np.quantile(d, .99):.4f} 最大 {d.max():.4f} ずれのあるレース {sorted(bad)}")
