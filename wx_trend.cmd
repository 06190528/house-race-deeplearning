@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
set TC=n60 n180 rt_d2 rt_d3 rt_vol
%RUN% analytical_aI.analysis.eval_nar_extra --extra trend --cols %TC% --with-b1 --out runs/nar_tr_s100 --workers 4 > logs\nar_tr_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra trend --cols %TC% --with-b1 --seed-base 200 --out runs/nar_tr_s200 --workers 4 > logs\nar_tr_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_v2_extra run --extra trend --cols %TC% --out runs/tr_s100 --seeds 5 --seed-base 100 --workers 4 > logs\tr_s100.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b35_s100 --cand runs/tr_s100 > logs\tr_cmp.out 2>&1
echo DONE > logs\trend1.done
