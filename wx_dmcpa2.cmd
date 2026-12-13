@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra M --cols m_vchg m_vnew m_nven m_lchg m_vchg3 --with-b1 --seed-base 200 --out runs/nar_M_s200 --workers 4 > logs\nar_M_s200.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra A --cols a_age_rt_dev a_gain180 a_gain365 --with-b1 --seed-base 200 --out runs/nar_A_s200 --workers 4 > logs\nar_A_s200.out 2>&1
echo DONE > logs\dmcpa2.done
