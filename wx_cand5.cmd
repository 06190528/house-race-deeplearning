@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/b28_s300 --objective resid --seeds 5 --seed-base 300 --workers 4 > logs\b28_s300.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra distcond --cols jd_win jd_win_rel td_win td_win_rel race_grade class_uplift horse_avg_race_level horse_quality_win_rate --out runs/g1_s300 --seeds 5 --seed-base 300 --workers 4 > logs\g1_s300.out 2>&1
echo CAND5_DONE > logs\cand5.done
