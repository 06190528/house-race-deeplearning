@echo off
cd /d C:\Users\meisn\mac-storage\house-race-deeplearning
set PYTHONUTF8=1
set PY=C:\Users\meisn\mac-storage\house-race-deeplearning\.venv-win\Scripts\python.exe
set RUN=%PY% -u -m analytical_aI.analysis.run_with_fixed_cache
%RUN% analytical_aI.analysis.eval_nar_extra --extra D --cols d_cog3_diff d_cog5_diff d_out_range d_top3_n d_best_diff --with-b1 --out runs/nar_D_s100 --workers 4 > logs\nar_D_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra M --cols m_vchg m_vnew m_nven m_lchg m_vchg3 --with-b1 --out runs/nar_M_s100 --workers 4 > logs\nar_M_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra C --cols c_tr_n c_ow_n c_tr_top c_jk_horse_n c_jk_horse_wr --with-b1 --out runs/nar_C_s100 --workers 4 > logs\nar_C_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra P --cols p_peak_gap p_peak_age p_rt_sd8 p_below_mean --with-b1 --out runs/nar_P_s100 --workers 4 > logs\nar_P_s100.out 2>&1
%RUN% analytical_aI.analysis.eval_nar_extra --extra A --cols a_age_rt_dev a_gain180 a_gain365 --with-b1 --out runs/nar_A_s100 --workers 4 > logs\nar_A_s100.out 2>&1
echo DONE > logs\dmcpa1.done
