"""mtd.npy = mt - mt10(他券種の水準の、10分前→5分前の変化)。brg.npy = brf に br_t90, br_l365 を足したもの(brf.py で作る)。"""
import numpy as np
np.save("mtd.npy", (np.load("mt.npy") - np.load("mt10.npy")).astype("float32")); print("mtd", np.isfinite(np.load("mtd.npy")).mean(0).round(3))
