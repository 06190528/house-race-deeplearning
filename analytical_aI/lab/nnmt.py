"""nn.py に他券種の列(mt.npy)を足した版。python nnmt.py <窓,窓,...> → preds/nnmt_w<窓>.npz。比較は出さない(stack.py で)。"""
import os, sys, json, numpy as np, labkit as K, nn as N
D = K.load(); m = np.load("mt.npy"); D.X = np.concatenate([np.asarray(D.X), m], 1).astype("float32"); D.feats = list(D.feats) + json.load(open("mt_cols.json")); del m
os.makedirs("preds", exist_ok=True); N.gradcheck()
for i in [int(x) for x in sys.argv[1].split(",")]:
    path = f"preds/nnmt_w{i}.npz"
    if os.path.exists(path): continue
    P, A = N.build(D, i); print(f"w{i} 入力 {A.shape[1]}", flush=True)
    s = np.mean([N.train_one(D, P, A, sd, i) for sd in N.SEEDS], 0); nv = P["nv"]; np.savez_compressed(path, f=s[nv:].astype("float32"), fv=s[:nv].astype("float32")); del P, A
