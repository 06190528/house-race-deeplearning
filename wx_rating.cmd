@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
set RCOLS=rt rt_rel rt_n rt_chg opp_ahead5 opp_behind5 opp_all5
set VCOLS=rt_dist_off rt_dist_n tataki prev_gap_log
%RUN% analytical_aI.analysis.eval_nar_extra --extra rating --cols %RCOLS% --out runs/nar_rt_s100 --workers 4 > logs\nar_rt_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra rating --cols %VCOLS% --with-b1 --out runs/nar_rtv_s100 --workers 4 > logs\nar_rtv_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_v2_extra run --extra rating --cols %RCOLS% --out runs/rt_s100 --seeds 5 --seed-base 100 --workers 4 > logs\rt_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_v2_extra run --extra rating --cols %VCOLS% --out runs/rtv_s100 --seeds 5 --seed-base 100 --workers 4 > logs\rtv_s100.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_s100 --cand runs/rt_s100 > logs\rt_cmp.out 2>&1
%PY% -m analytical_aI.analysis.eval_v2 compare --base runs/b28_s100 --cand runs/rtv_s100 > logs\rtv_cmp.out 2>&1
echo DONE > logs\rating1.done
