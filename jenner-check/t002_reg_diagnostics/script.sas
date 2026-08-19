/* Adapted from AI_Capstone_Final.sas (kristinabuzzell/581capstone).
   Original centers AI_Intensity/Emp_Prior/Avg_Wage from a multi-source
   SQL pipeline (see t001_ai_sector_pipeline for that stage), then feeds
   the centered NAICS-sector-year panel into PROC REG with VIF/COLLIN
   diagnostics and a PROC UNIVARIATE normality check on the residuals.
   Here naics_centered is supplied directly as a small inline dataset with
   the same columns the original regression step consumes (cAI1000, cEmp,
   cWage, Intx_Emp, Intx_Wage, Job_Loss_Pct), so the two PROC REG models
   and the PROC UNIVARIATE step run exactly as written against sample data. */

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
;
run;

proc reg data=naics_centered;
  model Job_Loss_Pct = cAI1000 cEmp cWage
        / vif collin;
  title "Base centered regression: Job_Loss on AI (centered) & controls";
run; quit;

proc reg data=naics_centered plots=diagnostics(unpack);
  model Job_Loss_Pct = cAI1000 cEmp cWage Intx_Emp Intx_Wage
        / vif collin;
  output out=reg_out p=Pred r=Resid;
  title "Moderation: centered AI w/ Emp & Wage interactions";
run; quit;

proc univariate data=reg_out normal;
  var Resid;
  histogram Resid / normal kernel;
  title "Residuals: normality check";
run;
