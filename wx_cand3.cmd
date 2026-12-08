@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra distcond --cols jd_win jd_win_rel td_win td_win_rel --out runs/f1_distcond_s100 --seeds 5 --seed-base 100 --workers 4 > logs\f1_distcond_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/e4_class_s200 --objective resid --seeds 5 --seed-base 200 --workers 4 --include race_grade class_uplift horse_avg_race_level horse_quality_win_rate > logs\e4_class_s200.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2_extra run --extra distcond --cols jd_win jd_win_rel td_win td_win_rel --out runs/f1_distcond_s200 --seeds 5 --seed-base 200 --workers 4 > logs\f1_distcond_s200.out 2>&1
echo CAND3_DONE > logs\cand3.done
