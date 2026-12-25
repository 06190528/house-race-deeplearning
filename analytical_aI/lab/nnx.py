"""NN に任意の列を足す版。python nnx.py <名前> <窓,窓> <npy名,..> → preds/<名前>_w<窓>.npz。比較は出さない(stack.py で)。"""
import os, sys, numpy as np, labkit as K, nn as N
name, wins, adds = sys.argv[1], [int(x) for x in sys.argv[2].split(",")], sys.argv[3].split(",")
D = K.load(); a = [np.load(n + ".npy").astype("float32") for n in adds]; D.X = np.concatenate([np.asarray(D.X)] + a, 1); D.feats = list(D.feats) + [f"x{j}" for j in range(sum(v.shape[1] for v in a))]; del a
os.makedirs("preds", exist_ok=True); N.gradcheck()
for i in wins:
    path = f"preds/{name}_w{i}.npz"
    if os.path.exists(path): continue
    P, A = N.build(D, i); print(f"w{i} 入力 {A.shape[1]}", flush=True)
    s = np.mean([N.train_one(D, P, A, sd, i) for sd in N.SEEDS], 0); nv = P["nv"]; np.savez_compressed(path, f=s[nv:].astype("float32"), fv=s[:nv].astype("float32")); del P, A
