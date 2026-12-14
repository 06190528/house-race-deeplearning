@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra R2 --cols rt2 rt2_rel rt2_n rt2_chg rt2_diff --with-b1 --out runs/nar_R2_s100 --workers 4 > logs\nar_R2_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_R2_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra R2 --cols rt2 rt2_rel rt2_n rt2_chg rt2_diff --with-b1 --seed-base 200 --out runs/nar_R2_s200 --workers 4 > logs\nar_R2_s200.out 2>&1
echo DONE > logs\r21.done
