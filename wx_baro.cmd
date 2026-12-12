@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra baro --cols baro baro_rel baro_rank uprise_rank baro_p1 baro_chg --out runs/baro_s100 --seeds 5 --seed-base 100 --workers 4 > logs\baro_s100.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_s100 --cand runs/baro_s100 > logs\baro_cmp.out 2>&1
echo DONE > logs\baro1.done
