@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
set RCOLS=rt rt_rel rt_n rt_chg opp_ahead5 opp_behind5 opp_all5
%RUN% analytical_aI.analysis.eval_nar_extra --extra rating --cols %RCOLS% --with-b1 --out runs/nar_rtb1_s100 --workers 4 > logs\nar_rtb1_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_v2 run --out runs/b35_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 > logs\b35_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_v2 run --out runs/b35_s200 --objective resid --seeds 5 --seed-base 200 --workers 4 > logs\b35_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_v2 run --out runs/b35_holdout --objective resid --seeds 10 --seed-base 100 --workers 4 --holdout > logs\b35_holdout.out 2>&1
echo DONE > logs\b35.done
