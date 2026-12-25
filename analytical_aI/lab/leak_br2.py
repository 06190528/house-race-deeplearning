"""切り詰め検査: 2025-06-01 以降の行を捨てて作り直し、それより前の評価行の値が全版と一致するか。あわせて2025-06-01より後の日付の行は欠けるので比べない。
使い方: python leak_br.py"""
import os, subprocess, sys, numpy as np, labkit as K
D = K.load(); k = D.date < np.datetime64("2025-06-01")
for a in (["t90", "time", "90", "1.0", "20"], ["l365", "l3f", "365", "2.0", "30"]):

    r = subprocess.run([sys.executable, "-u", "-W", "ignore", "batch_rating.py", *a], env=dict(os.environ, BR_CUT="2025-06-01"), capture_output=True, text=True)
    if r.returncode: print(r.stderr[-1500:]); raise SystemExit(1)
    x, y = np.load(f"br_{a[0]}.npz")["O"][k], np.load(f"br_{a[0]}_cut.npz")["O"][k]
    d = np.abs(np.nan_to_num(x) - np.nan_to_num(y)); print(a[0], "行", int(k.sum()), "最大差", float(d.max()), "0.001超の割合", float((d > 1e-3).mean()), "欠けの違い", int((np.isnan(x) != np.isnan(y)).sum()), flush=True)
