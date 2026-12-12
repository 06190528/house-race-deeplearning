@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
%PY% -u -m analytical_aI.analysis.run_with_fixed_cache analytical_aI.analysis.eval_nar_g1 --seeds 5 --seed-base 100 --workers 4 --out runs/nar_sire_s100 --bundles SIRE > logs\nar_sire_s100.out 2>&1
echo DONE > logs\nar_sire1.done
