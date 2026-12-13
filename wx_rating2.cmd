@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
set RCOLS=rt rt_rel rt_n rt_chg opp_ahead5 opp_behind5 opp_all5
%RUN% analytical_aI.analysis.eval_nar_extra --extra rating --cols %RCOLS% --seed-base 200 --out runs/nar_rt_s200 --workers 4 > logs\nar_rt_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra rating_pl --cols %RCOLS% --out runs/nar_rtpl_s100 --workers 4 > logs\nar_rtpl_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra rating --cols rt rt_rel rt_n rt_chg --out runs/nar_rt0_s100 --workers 4 > logs\nar_rt0_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_v2_extra run --extra rating --cols %RCOLS% --out runs/rt_s200 --seeds 5 --seed-base 200 --workers 4 > logs\rt_s200.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_s200 --cand runs/rt_s200 > logs\rt_cmp200.out 2>&1
echo DONE > logs\rating2.done
