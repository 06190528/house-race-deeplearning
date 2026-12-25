"""後半窓の学習だけ(比較は出さない)。python confirm_train.py <窓> → mt の5本を preds に作る"""
import os, sys, subprocess
os.environ["LAB_CONFIRM"] = "1"; os.environ["LAB_NOCMP"] = "1"
subprocess.run([sys.executable, "-u", "-W", "ignore", "train.py", "mt", sys.argv[1], "100,101,102,103,104", "add=mt"], check=True)
