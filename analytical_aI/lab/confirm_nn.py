"""後半窓の NN(mt入り)の学習だけ。python confirm_nn.py 4,5"""
import os, sys, runpy
os.environ["LAB_CONFIRM"] = "1"; runpy.run_path("nnmt.py", run_name="__main__")
