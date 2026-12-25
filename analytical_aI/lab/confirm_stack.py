import os, sys, runpy
os.environ["LAB_CONFIRM"] = "1"
sys.argv = ["stack.py", "FINAL_confirm_w45", "4,5", "mt:100-101-102-103-104+nnmt"]
runpy.run_path("stack.py", run_name="__main__")
