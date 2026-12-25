"""br_*.npz を木の列にする: θ, φ, 重み合計, θと φ のレース内の差。python brf.py <出力名> <br名> ..."""
import sys, numpy as np, labkit as K
D = K.load(); r = D.race; out = []
for n in sys.argv[2:]:
    O = np.load(f"br_{n}.npz")["O"]; out.append(O)
    for j in (0, 1):
        x = O[:, j].astype(float); ok = np.isfinite(x); m = np.bincount(r, np.where(ok, x, 0)) / np.maximum(np.bincount(r, ok), 1); out.append((x - m[r])[:, None].astype("float32"))
a = np.concatenate(out, 1).astype("float32"); np.save(sys.argv[1] + ".npy", a); print(a.shape)
