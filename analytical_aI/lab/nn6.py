"""nnbr の乱数を3本足して計6本にする(設定は同じ)。python nn6.py → preds/nnbr6_w<窓>.npz"""
import subprocess, sys, numpy as np, nn as N, runpy
N.SEEDS = [3, 4, 5]; sys.argv = ["nnx.py", "nnbrB", "0,1,2,3", "mt,brg"]; runpy.run_path("nnx.py", run_name="__main__")
for i in range(4):
    a, b = np.load(f"preds/nnbr_w{i}.npz"), np.load(f"preds/nnbrB_w{i}.npz"); np.savez_compressed(f"preds/nnbr6_w{i}.npz", f=(a["f"] + b["f"]) / 2, fv=(a["fv"] + b["fv"]) / 2)
print("済")
