@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra rating --cols rt rt_rel rt_n rt_chg opp_ahead5 opp_behind5 opp_all5 --out runs/rt_holdout --seeds 10 --seed-base 100 --workers 4 --holdout > logs\rt_holdout.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_holdout --cand runs/rt_holdout > logs\rt_holdout_cmp.out 2>&1
echo DONE > logs\rating3.done
