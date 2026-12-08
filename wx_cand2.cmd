@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/e1_rest_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include days_since_last_race days_since_last_race_relative > logs\e1_rest_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/e2_trainer_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include trainer_win_rate_expanding trainer_win_rate_expanding_relative jockey_changed jockey_change_upgrade > logs\e2_trainer_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/e3_sirecond_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include sire_course_win_rate sire_track_condition_win_rate sire_distance_shorten_win_rate maternal_sire_win_rate_expanding > logs\e3_sirecond_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/e4_class_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include race_grade class_uplift horse_avg_race_level horse_quality_win_rate > logs\e4_class_s100.out 2>&1
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_v2 run --out runs/e5_exp_s100 --objective resid --seeds 5 --seed-base 100 --workers 4 --include horse_career_count pci_diff > logs\e5_exp_s100.out 2>&1
echo CAND2_DONE > logs\cand2.done
