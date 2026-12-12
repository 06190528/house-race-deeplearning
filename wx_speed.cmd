@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
set SC=sf_last sf_mean3 sf_best5 sf_ewm sf_rel
%RUN% analytical_aI.analysis.eval_nar_extra --extra speed --cols %SC% --with-b1 --out runs/nar_sf_s100 --workers 4 > logs\nar_sf_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra speed --cols %SC% --with-b1 --seed-base 200 --out runs/nar_sf_s200 --workers 4 > logs\nar_sf_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_v2_extra run --extra speed --cols %SC% --out runs/sf_s100 --seeds 5 --seed-base 100 --workers 4 > logs\sf_s100.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b35_s100 --cand runs/sf_s100 > logs\sf_cmp.out 2>&1
echo DONE > logs\speed1.done
