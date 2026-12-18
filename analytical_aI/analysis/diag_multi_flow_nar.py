"""馬連・3連単の「直前の資金の入り方」× 的中率・ROI の診断(事前登録 memos/prereg_multi_flow.md。探索・記述用)。
使い方: .venv/bin/python3 -m analytical_aI.analysis.diag_multi_flow_nar [--reparse]
入力: functions/scrape/keibaoddsRawJsonData_nar/*.json(全NAR。他券種の時系列を含む生データ)、data/cache/extra_O.pkl(o_last)、前処理キャッシュ(結果・確定オッズ)
中間: data/cache/multi_flow_nar.pkl(race_id,horse_number,券種,s_total/s_mid/s_late。--reparse で作り直し)
信号: 馬ごとの投票率 v(その券種の票のうちその馬が絡む割合)。s_total=log(v_最終/v_5分以上前の最新点)、s_mid=log(v_最後のclock/v_5分前)、s_late=log(v_最終/v_最後のclock)。レース内平均を引く。
出力: 信号の10等分ごとの 実際の単勝勝率・複勝圏率・最後の時点/確定市場の予想勝率・単勝ROI(確定オッズで払戻)。締切後の「最終」を含むので売買できる信号ではない(情報の含み方の診断)。
"""
import argparse, glob, json, os, re
import numpy as np, pandas as pd
root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
RAW = os.path.join(root, "functions/scrape/keibaoddsRawJsonData_nar"); CACHE = os.path.join(root, "data/cache/multi_flow_nar.pkl")
TYPES = ("umaren", "tierce")


def mins(s):
    m = re.match(r"\s*(\d{1,2}):(\d{2})", s or ""); return int(m.group(1)) * 60 + int(m.group(2)) if m else None


def parse():
    rows = []
    for p in sorted(glob.glob(os.path.join(RAW, "*.json"))):
        try: d = json.load(open(p, encoding="utf-8"))
        except ValueError: continue
        for r in (d.get("nar_info") or {}).get("race_info") or []:
            rid = (r.get("link_info") or {}).get("netkeiba"); post = mins((r.get("race_info") or {}).get("race_time"))
            tl = (r.get("odds_info") or {}).get("time_odds_times") or {}
            if not rid or post is None: continue
            for t in TYPES:
                labs = tl.get(t) or []
                if not labs or labs[0] != "最終": continue
                clock = [(i, post - mins(l)) for i, l in enumerate(labs) if mins(l) is not None and l != "最終"]
                clock = [(i, mb) for i, mb in clock if mb >= 0]
                if len(clock) < 3: continue
                last_i = clock[0][0]; five = next((i for i, mb in clock if mb >= 5), None)
                if five is None: continue
                for hn, h in (r.get("horse_info") or {}).items():
                    v = (h.get("time_vote_rates") or {}).get(t) or []
                    if len(v) != len(labs): continue
                    vf, vl, v5 = v[0], v[last_i], v[five]
                    if min(vf, vl, v5) <= 0: continue
                    rows.append((str(rid), int(hn), t, np.log(vf / v5), np.log(vl / v5), np.log(vf / vl)))
    d = pd.DataFrame(rows, columns=["race_id", "horse_number", "type", "s_total", "s_mid", "s_late"])
    for c in ("s_total", "s_mid", "s_late"): d[c] = d[c] - d.groupby(["race_id", "type"])[c].transform("mean")
    d.to_pickle(CACHE); return d


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--reparse", action="store_true"); a = ap.parse_args()
    f = parse() if (a.reparse or not os.path.exists(CACHE)) else pd.read_pickle(CACHE)
    print("解析: 行", len(f), "レース", f.race_id.nunique())
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH)); df["race_id"] = df["race_id"].astype(str)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex.race_id.astype(str)
    base = df[["race_id", "horse_number", "rank", "odds"]].merge(ex[["race_id", "horse_number", "o_last"]], on=["race_id", "horse_number"])
    base = base[base.odds.notna() & (base.odds > 0) & base.o_last.notna()].copy()
    n = base.groupby("race_id").horse_number.transform("size"); base["win"] = base["rank"] == 1; base["top"] = np.where(n >= 8, base["rank"] <= 3, base["rank"] <= 2)
    base["p_last"] = 1 / base.o_last; base["p_last"] /= base.groupby("race_id").p_last.transform("sum")
    base["p_fin"] = 1 / base.odds; base["p_fin"] /= base.groupby("race_id").p_fin.transform("sum"); base["ret"] = np.where(base.win, base.odds, 0.0)
    for t in TYPES:
        m = base.merge(f[f.type == t], on=["race_id", "horse_number"])
        print(f"\n######## {t}: レース{m.race_id.nunique()} 馬{len(m)} ########")
        for sig, lab in (("s_total", "直前の約5分(5分前〜最終)"), ("s_late", "直前1〜2分(最後のclock〜最終)"), ("s_mid", "5分前〜最後のclock")):
            m["dec"] = pd.qcut(m[sig].rank(method="first"), 10, labels=False)
            g = m.groupby("dec").agg(n=("win", "size"), 動き=(sig, "mean"), 勝率=("win", "mean"), 複勝圏率=("top", "mean"), 最後の時点の市場=("p_last", "mean"), 確定市場=("p_fin", "mean"), ROI=("ret", "mean"))
            for c in ("勝率", "複勝圏率", "最後の時点の市場", "確定市場", "ROI"): g[c] *= 100
            g["勝率/確定市場"] = g.勝率 / g.確定市場
            print(f"\n[{lab}] 行0=投票率が最も減った … 行9=最も増えた"); print(g.round(2).to_string())


if __name__ == "__main__":
    main()
