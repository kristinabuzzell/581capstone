/* Adapted from AICapstoneFinalUpdated.sas (kristinabuzzell/581capstone).
   Original feeds the centered NAICS-sector-year panel (see
   t001_ai_sector_pipeline for that stage) into PROC ROBUSTREG with MM
   estimation, diagnostics/leverage output captured via ODS OUTPUT, then
   scales leverage and plots it against the robust residuals. Here
   naics_centered is supplied directly with the same columns the original
   consumes, so the ODS OUTPUT capture, the scaling step, and the robust
   regression itself run unmodified against sample data. */

data naics_centered;
  input NAICS $ Year_Curr Job_Loss_Pct cAI1000 cEmp cWage Intx_Emp Intx_Wage;
  datalines;
51 2023 0.0224 12.4 410000 -1800 -22320 -2412000
51 2024 0.0230 18.9 340000 3400 6426000 64260000
62 2023 -0.0131 4.1 -290000 -3100 -1189000 -12710000
62 2024 -0.0141 9.6 -170000 1900 18240000 18240000
52 2023 0.0089 -6.2 210000 -900 -1302000 5580000
52 2024 0.0102 -1.7 -140000 1300 -2210000 -2210000
54 2023 0.0305 22.7 -580000 -2600 -13166000 -59020000
54 2024 0.0318 27.1 -390000 -1100 -29810000 -29810000
55 2023 0.0057 -3.4 90000 600 -306000 -2040000
55 2024 0.0063 1.9 -60000 -1400 -114000 -2660000
56 2023 -0.0042 8.8 150000 -2100 1320000 -18480000
56 2024 -0.0038 5.3 -80000 800 -424000 4240000
81 2023 0.0176 15.6 260000 -1700 4056000 -26520000
81 2024 0.0182 20.1 190000 2600 3819000 52260000
72 2023 -0.0201 -9.7 -340000 -3800 3298000 36860000
72 2024 -0.0188 -4.2 -210000 -900 882000 3780000
;
run;

ods output Diagnostics=mm_diag;

proc robustreg data=naics_centered method=mm;
  model Job_Loss_Pct = cAI1000 cEmp cWage Intx_Emp Intx_Wage / diagnostics leverage;
  title "Robust Regression using MM Estimation";
run;

ods output close;

proc contents data=mm_diag;
run;

data mm_diag_scaled;
  set mm_diag;
  Leverage_Scaled = Leverage / max(Leverage);
run;

proc print data=mm_diag_scaled noobs;
  title "Scaled leverage vs. robust residuals (MM estimation)";
run;
