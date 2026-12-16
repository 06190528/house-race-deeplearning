"""採否の補助指標: 「確定市場との混合の改善」の増分(候補 - 基準)を、runs/*/ の予測pklから出す。再学習なし。
使い方: .venv/bin/python3 -m analytical_aI.analysis.eval_mix_gain [--a 0.3] [--boot 1000] [--runs nar_O_s100 nar_A_s100 ...]
定義: gain = 勝ち馬の log p_a - log pk_final(p_a ∝ pk_final^(1-a) pm^a、レース内正規化。a=0.3固定)。
  増分 Δ = gain(候補) - gain(基準)。同じレースで対にする。「最終オッズが発走前と全頭同じ」レース(発走前オッズ=確定オッズで、締切直前の動きが無かったレース。そこは改善が大きく出る(発走前市場に勝つ分)ため、確定市場に無い情報の測定からは分けて見る。
  その他25%・南関東7%、WORKLOG 20261216)は除く。競馬場群=その他/南関東(場コード42-45)。CIはレース単位ブートストラップ(99%)。
位置づけ: **記述用(descriptive)**。採否の既存ゲート(LL差・4窓・seed200)は変えない。データの穴(WORKLOG 20261216)を埋める前の暫定値。
  候補が多いので、下限>0 でも「採用」とは読まない(試行数が増える)。
出力: 標準出力。memos/logs/eval_mix_gain.txt に tee してよい。
"""
import argparse, glob, os, re
import numpy as np, pandas as pd
from analytical_aI.analysis.diag_thin_market_nar import root, race_gain


def read(run, name):
    fs = sorted(glob.glob(os.path.join(root, "runs", run, f"{name}_w[0-9].pkl")))
    if not fs: return None
    d = pd.concat([pd.read_pickle(f) for f in fs], ignore_index=True)
    rid = d.race_id.astype(str); d["grp"] = np.where(rid.str[4:6].isin(["42", "43", "44", "45"]), "南関東", "その他")
    for c in ("pm", "pk_final"): d[c] = d[c] / d.groupby("race_id")[c].transform("sum")
    same = pd.Series(np.isclose(d.o_final, d.o_used, rtol=1e-9), index=d.index).groupby(d.race_id).transform("all")
    return d[~same].reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--a", type=float, default=0.3); ap.add_argument("--boot", type=int, default=1000); ap.add_argument("--runs", nargs="*")
    o = ap.parse_args(); rng = np.random.default_rng(7)
    runs = o.runs or sorted(os.path.basename(p) for p in glob.glob(os.path.join(root, "runs", "nar_*")))
    rows = []
    for run in runs:
        names = sorted({re.sub(r"_w[0-9]\.pkl$", "", os.path.basename(p)) for p in glob.glob(os.path.join(root, "runs", run, "*_w[0-9].pkl"))})
        base = read(run, "base")
        if base is None: continue
        gb = race_gain(base, o.a); grp = base.drop_duplicates("race_id").set_index("race_id").grp
        for nm in names:
            if nm == "base": continue
            c = read(run, nm)
            if c is None: continue
            gc = race_gain(c, o.a); idx = gb.index.intersection(gc.index)
            if len(idx) < 500: continue
            delta = (gc.reindex(idx) - gb.reindex(idx)); g = grp.reindex(idx)
            row = {"run": run, "候補": nm, "n": len(idx)}
            for lab, m in (("全体", np.ones(len(idx), bool)), ("その他", (g == "その他").values), ("南関東", (g == "南関東").values)):
                v = delta.values[m]
                if len(v) < 300: row[lab] = "n<300"; continue
                bs = np.array([v[rng.integers(0, len(v), len(v))].mean() for _ in range(o.boot)])
                row[lab] = f"{v.mean():+.5f} [{np.quantile(bs, .005):+.5f},{np.quantile(bs, .995):+.5f}]"
            rows.append(row)
    print(f"a={o.a}  Δ=gain(候補)-gain(基準)  最終が発走前と異なるレースのみ  [99%CI]  ※記述用・暫定(穴埋め前)")
    print(pd.DataFrame(rows).to_string(index=False))


if __name__ == "__main__":
    main()
