"""馬連の直前の資金流入(売買可能な信号 s_mid)の再検証(事前登録 memos/prereg_multi_flow_revalidate.md。規則は固定)。
使い方:
  .venv/bin/python3 -m analytical_aI.analysis.diag_multi_flow_revalidate --parse-others   # 他券種5種の時系列を作る(数分〜十数分。data/cache/multi_flow_nar_others.pkl)
  .venv/bin/python3 -m analytical_aI.analysis.diag_multi_flow_revalidate                  # 検定(主=馬連、副=他券種があれば)
規則: s_mid(レース内平均を引いた log(v_最後のclock/v_5分以上前))≥c の馬に単勝100円、払戻=確定オッズ。c=2024-01-01より前の s_mid の90%点。検証=2024-01-01以降。
判定: P1=検証期間のROI 95%CI(レース単位ブートストラップ)下限>100% かつ 3年中2年以上>100% かつ 競馬場群(その他/南関東)の両方>100%。P2=単勝の動きも大きい馬を除いてもROI>100%(記述)。
"""
import argparse, os
import numpy as np, pandas as pd
from analytical_aI.analysis import diag_multi_flow_nar as M
root = M.root; CUT = pd.Timestamp("2024-01-01")
OTHERS = ("huku", "wakuhuku", "wide", "umatan", "trio")


def roi_ci(s, B=2000, seed=7):
    rng = np.random.default_rng(seed)
    g = s.groupby("race_id").agg(n=("ret", "size"), r=("ret", "sum")); n, r = g.n.values, g.r.values; k = len(g)
    bs = np.array([r[ix].sum() / n[ix].sum() * 100 for ix in (rng.integers(0, k, k) for _ in range(B))])
    return int(n.sum()), r.sum() / n.sum() * 100, np.quantile(bs, .025), np.quantile(bs, .975)


def fmt(s, lab):
    if len(s) < 200: return f"  {lab}: 賭け{len(s)} (少なすぎる)"
    n, pt, lo, hi = roi_ci(s); return f"  {lab}: 賭け{n} 的中率{s.win.mean()*100:.2f}% ROI {pt:.1f}% [{lo:.1f},{hi:.1f}]"


def build_base():
    from analytical_aI.data.loader import load_and_preprocess_data
    from analytical_aI.config.index import DATA_PATH
    df, _ = load_and_preprocess_data(str(DATA_PATH)); df["race_id"] = df["race_id"].astype(str)
    ex = pd.read_pickle(os.path.join(root, "data/cache/extra_O.pkl")); ex["race_id"] = ex.race_id.astype(str)
    b = df[["race_id", "date", "horse_number", "rank", "odds"]].merge(ex[["race_id", "horse_number", "o_d5_rel"]], on=["race_id", "horse_number"], how="left")
    b = b[b.odds.notna() & (b.odds > 0)].copy(); b["date"] = pd.to_datetime(b["date"]); b["win"] = b["rank"] == 1; b["ret"] = np.where(b.win, b.odds, 0.0)
    b["grp"] = np.where(b.race_id.str[4:6].isin(["42", "43", "44", "45"]), "南関東", "その他"); return b


def run_type(b, f, t, verbose):
    m = b.merge(f[f.type == t][["race_id", "horse_number", "s_mid"]], on=["race_id", "horse_number"])
    c = m[m.date < CUT].s_mid.quantile(0.9); sel = m[m.s_mid >= c]; oot = sel[sel.date >= CUT]
    print(f"\n==== {t}: 規則 s_mid>={c:.4f}(2024年より前の90%点)  対象レース{m.race_id.nunique()} ====")
    print(fmt(sel[sel.date < CUT], "参考(カットオフ期間 2021-07〜2023-12)"))
    print(fmt(oot, "検証期間 2024-01以降(主)")); res = {"all": roi_ci(oot)[1:] if len(oot) > 200 else None}
    yrs = {}
    for y in (2024, 2025, 2026):
        s = oot[oot.date.dt.year == y]; print(fmt(s, f"  {y}年")); yrs[y] = s.ret.mean() * 100 if len(s) > 200 else np.nan
    gs = {}
    for g in ("その他", "南関東"):
        s = oot[oot.grp == g]; print(fmt(s, f"  競馬場群 {g}")); gs[g] = s.ret.mean() * 100 if len(s) > 200 else np.nan
    if verbose and "o_d5_rel" in oot:
        q = b[(b.date < CUT) & b.o_d5_rel.notna()].o_d5_rel.quantile(0.1)
        mv = oot[oot.o_d5_rel <= q]; nm = oot[(oot.o_d5_rel > q)]
        print(f"  [独立性] 単勝のオッズも大きく下がった(o_d5_rel<={q:.3f}): ", fmt(mv, "").strip()); print("  [独立性] 単勝は大きく動いていない(それ以外):         ", fmt(nm, "").strip())
    if res["all"]:
        ok = res["all"][1] > 100 and sum(v > 100 for v in yrs.values()) >= 2 and all(v > 100 for v in gs.values())
        print(f"  P1 {'成立' if ok else '不成立(根拠なし・保留)'}: CI下限{res['all'][1]:.1f}%  100%超の年 {sum(v > 100 for v in yrs.values())}/3  競馬場群 {gs}")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--parse-others", action="store_true"); a = ap.parse_args()
    if a.parse_others:
        M.TYPES = OTHERS; M.CACHE = os.path.join(root, "data/cache/multi_flow_nar_others.pkl"); d = M.parse(); print("解析 完了", len(d), "行"); return
    f = pd.read_pickle(M.CACHE); b = build_base(); print("基礎データ: 馬", len(b), "レース", b.race_id.nunique(), " 期間", b.date.min().date(), "〜", b.date.max().date())
    run_type(b, f, "umaren", True)
    oth = os.path.join(root, "data/cache/multi_flow_nar_others.pkl")
    if os.path.exists(oth):
        fo = pd.read_pickle(oth); print("\n######## 副(記述のみ): 他券種 ########")
        for t in OTHERS: run_type(b, fo, t, False)
    run_type(b, f, "tierce", False)


if __name__ == "__main__":
    main()
