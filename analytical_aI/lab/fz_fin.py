import runpy, sys
sys.argv = ["freeze.py", "finish"]; runpy.run_path("freeze.py", run_name="__main__")
sys.argv = ["freeze.py", "check"]; runpy.run_path("freeze.py", run_name="__main__")
