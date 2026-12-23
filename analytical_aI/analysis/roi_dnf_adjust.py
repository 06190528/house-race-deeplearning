"""NAR単勝の回収率(report_nar_roi)を、集計から抜けている競走中止の馬の分だけ補正する(記述用)。
背景: 着順の無い馬は前処理で除かれる。取消・除外は返還なので影響しないが、競走中止は外れになるので、抜けると回収率が高く出る。
使い方: 1) Mac: python -m analytical_aI.analysis.roi_dnf_adjust extract <出力.pkl>   (raceData のNAR全レースから競走中止の馬と確定オッズを取り出す。約20秒)
        2) Windows: python -m analytical_aI.analysis.roi_dnf_adjust report <その.pkl> --pred combo5=505465dbd1 [--seeds 100 200]
補正: ①中止の馬がいたレースは、他の馬の勝率を (1−中止馬の市場確率) 倍に戻して選び直す ②中止の馬の購入点数は、同じオッズ帯で実際に買った割合×係数(1倍と3倍)で見積もる(中止馬はモデルの予測が無いため推定)
上限: 中止の馬を全部買っていたとした場合。1番人気は、中止馬のほうが低オッズなら置き換える(推定なし。ただし中止馬は確定オッズで代用)。
"""
import argparse, json, multiprocessing as mp, os
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")); D = os.path.join(root, "functions/scrape/raceData"); BAND = [0, 2, 3, 5, 10, 20, 50, 100, 1e9]


def one(f):
    x = json.load(open(os.path.join(D, f))); return [(str(x["race_id"]), int(h["horse_number"]), float(h["odds"])) for h in x["horses"] if h.get("rank") == "中" and h.get("odds")]


def report(a):
    from analytical_aI.analysis import eval_nar_t0 as T
    q = pd.read_pickle(a.file); tid = json.load(open(T.META))["id"]; first = True
    for sd in a.seeds:
        for nm, h in (x.split("=") for x in a.pred):
            r = pd.concat([pd.read_pickle(os.path.join(T.root, "runs/nar_t0", tid, f"s{sd}x5", f"{h}_w{i}.pkl")) for i in range(4)], ignore_index=True); d = q[q.race_id.isin(set(r.race_id))].copy()
            ov = (1 / r.o_final).groupby(r.race_id).sum(); d["p"] = 1 / d.odds; s = d.groupby("race_id").p.sum(); pd_ = (s / (s + ov.reindex(s.index))); k = 1 - r.race_id.map(pd_).fillna(0).values; pay = r.win.astype(int) * r.o_final
            if first:
                first = False; print("レース", r.race_id.nunique(), "馬", len(r), "競走中止", len(d), f"({len(d)/(len(r)+len(d)):.3%})", "中止がいたレース", d.race_id.nunique())
                fv = r.loc[r.groupby("race_id").o_used.idxmin()].set_index("race_id"); lo = d.groupby("race_id").odds.min().reindex(fv.index); lost = (lo < fv.o_used).values; g = (fv.win.astype(int) * fv.o_final).values
                print(f"1番人気: 集計 {g.mean()*100:.1f}% → 補正 {(g*~lost).mean()*100:.1f}% (中止馬が1番人気 {lost.sum()}レース)"); al = pay.sum() / len(r); print(f"全馬: 集計 {al*100:.1f}% → 補正 {pay.sum()/(len(r)+len(d))*100:.1f}%")
            b, db = np.digitize(r.o_final, BAND), np.digitize(d.odds, BAND)
            for e in (1.0, 1.1, 1.2):
                m0 = ((r.pm >= .05) & (r.pm * r.o_used >= e)).values; pm = r.pm * k; m = ((pm >= .05) & (pm * r.o_used >= e)).values
                rate = pd.Series(m).groupby(b).mean(); n = float(pd.Series(db).map(rate).fillna(0).sum()); f = lambda mm, x: pay[mm].sum() / (mm.sum() + x) * 100
                print(f"{nm} s{sd} EV≥{e}: 集計 {f(m0,0):.1f}%({m0.sum()}点) → 選び直し {f(m,0):.1f}%({m.sum()}点) → 中止馬の推定 {n:.0f}点を足して {f(m,n):.1f}% / 3倍なら {f(m,3*n):.1f}% / 全部買った場合(下限) {f(m,len(d)):.1f}%")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("cmd", choices=["extract", "report"]); ap.add_argument("file"); ap.add_argument("--pred", nargs="+"); ap.add_argument("--seeds", nargs="+", default=["100", "200"]); a = ap.parse_args()
    if a.cmd == "report": return report(a)
    fs = [f for f in os.listdir(D) if f.endswith(".json") and int(f[4:6]) > 10 and f[4:6] != "65"]
    with mp.Pool(8) as p: x = pd.DataFrame([y for z in p.imap_unordered(one, fs, chunksize=500) for y in z], columns=["race_id", "horse_number", "odds"])
    x.to_pickle(a.file); print("レース", len(fs), "競走中止", len(x))


if __name__ == "__main__":
    main()
