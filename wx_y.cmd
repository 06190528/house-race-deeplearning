@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
:wait
if not exist logs\z1.done (timeout /t 30 /nobreak >nul & goto wait)
%RUN% analytical_aI.analysis.eval_nar_extra --extra Y --cols y_temp_off y_temp_n y_rain_off y_rain_n y_hum_off y_hum_n --with-b1 --out runs/nar_Y_s100 --workers 4 > logs\nar_Y_s100.out 2>&1
findstr /C:"\"accept\": true" runs\nar_Y_s100\result.json >nul && %RUN% analytical_aI.analysis.eval_nar_extra --extra Y --cols y_temp_off y_temp_n y_rain_off y_rain_n y_hum_off y_hum_n --with-b1 --seed-base 200 --out runs/nar_Y_s200 --workers 4 > logs\nar_Y_s200.out 2>&1
echo DONE > logs\y1.done
