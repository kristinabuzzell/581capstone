/* Adapted from AICapstoneFinalUpdated.sas (kristinabuzzell/581capstone).
   Original reads three external sources via PROC IMPORT against hardcoded
   paths (a LinkedIn AI/ML job-postings CSV, a LinkedIn-sector -> NAICS
   mapping CSV, and BLS OEWS national-industry xlsx extracts for 2022-2024).
   Here the same three sources are supplied as small inline DATALINES blocks
   with the same column shapes/types the original script consumes, so the
   real SQL joins, sector mapping, AI-intensity calc, and PROC MEANS
   centering logic run unmodified against sample data. */

data linkedin_raw;
  infile datalines dlm='|' dsd;
  length title $60 location $30 companyName $30 workType $50 sector $60;
  input title $ location $ companyName $ workType $ sector $;
  datalines;
AI/ML Engineer|New York, NY|Wesper|Engineering and Information Technology|Internet Publishing
Software Engineer - AI/ML Systems|Redwood City, CA|Snorkel AI|Engineering and Information Technology|Software Development
Data Scientist|Austin, TX|Acme Analytics|Data and Analytics|Software Development
Machine Learning Engineer|Boston, MA|Health Vertex|Engineering and Information Technology|Hospitals and Health Care
ML Ops Engineer|Seattle, WA|CloudNine|Engineering and Information Technology|Software Development
AI Research Scientist|San Francisco, CA|DeepWorks|Research|Software Development
Applied Scientist|New York, NY|Wesper|Engineering and Information Technology|Internet Publishing
Data Analyst, AI Products|Chicago, IL|Acme Analytics|Data and Analytics|Software Development
AI Solutions Architect|Denver, CO|HealthVertex|Engineering and Information Technology|Hospitals and Health Care
Computer Vision Engineer|Austin, TX|Snorkel AI|Engineering and Information Technology|Software Development
;
run;

data linkedin_clean;
  set linkedin_raw(keep=sector);
  sector_u = upcase(strip(sector));
  drop sector;
run;

data sector_map_raw;
  infile datalines dlm='|' dsd;
  length sector $80;
  input sector $ NAICS_num;
  datalines;
Software Development|51
Internet Publishing|51
Hospitals and Health Care|62
Data and Analytics|51
;
run;

data sector_map;
  set sector_map_raw(rename=(NAICS_num=NAICS_num sector=sector_raw));
  sector_u = upcase(strip(sector_raw));
  NAICS = put(NAICS_num, z2.);
  keep sector_u NAICS;
run;

/* BLS OEWS national-industry extracts (2022-2024), one small mock raw table
   in place of the three xlsx PROC IMPORTs the original %import_and_clean
   macro performs; TOT_EMP/A_MEDIAN kept as character with embedded commas,
   matching the raw BLS export format the original script's compress(...,'kd')
   cleans up. The %import_and_clean macro itself (year-parameterized
   import + cleanup) runs unmodified against this mock raw table. */
data raw_bls_mock;
  length NAICS $5 OCC_CODE $7 NAICS_TITLE $200 TOT_EMP_char $12 A_MEDIAN_char $12 Year 8;
  input Year NAICS $ OCC_CODE $ NAICS_TITLE $ TOT_EMP_char $ A_MEDIAN_char $;
  datalines;
2022 51 00-0000 Information 3,120,000 62,500
2022 62 00-0000 Health_Care_and_Social_Assistance 8,410,000 58,200
2023 51 00-0000 Information 3,050,000 64,000
2023 62 00-0000 Health_Care_and_Social_Assistance 8,520,000 60,100
2024 51 00-0000 Information 2,980,000 66,200
2024 62 00-0000 Health_Care_and_Social_Assistance 8,640,000 61,900
;
run;

%macro import_and_clean(year);
  data raw_bls&year;
    set raw_bls_mock;
    where Year = &year;
  run;

  data bls&year;
    length NAICS $5 OCC_CODE $7 NAICS_TITLE $200;
    set raw_bls&year(rename=(TOT_EMP_char=TOT_EMP_char2 A_MEDIAN_char=A_MEDIAN_char2));
    Year     = &year;
    TOT_EMP  = input(compress(TOT_EMP_char2,,'kd'), best12.);
    A_MEDIAN = input(compress(A_MEDIAN_char2,,'kd'), best12.);
    keep Year NAICS NAICS_TITLE OCC_CODE TOT_EMP A_MEDIAN;
  run;
%mend import_and_clean;

%import_and_clean(2022);
%import_and_clean(2023);
%import_and_clean(2024);

data bls_all;
  set bls2022 bls2023 bls2024;
run;

data bls_totals;
  set bls_all;
  where OCC_CODE = '00-0000';
run;

proc sql;
  create table ai_by_sector as
  select
    sector_u,
    count(*) as postings
  from linkedin_clean
  where sector_u ne ""
  group by sector_u
  ;
quit;

proc sql;
  create table ai_by_naics as
  select
    m.NAICS,
    sum(s.postings) as AI_Postings_By_NAICS
  from ai_by_sector as s
    inner join sector_map as m
     on index(s.sector_u, m.sector_u) > 0
  group by m.NAICS
  ;
quit;

proc sql;
  create table bls_naics_merged as
  select
    B.Year,
    B.NAICS,
    B.NAICS_TITLE,
    B.TOT_EMP      as Total_Employment,
    B.A_MEDIAN     as Avg_Median_Wage,
    coalesce(N.AI_Postings_By_NAICS, 0) as AI_Postings_By_Sector
  from bls_totals as B
  left join ai_by_naics as N
    on B.NAICS = N.NAICS
  order by B.Year, B.NAICS
  ;
quit;

proc sql;
  create table naics_analysis as
  select
    curr.NAICS,
    curr.Year    as Year_Curr,
    prev.Year    as Year_Prev,
    prev.Total_Employment as Emp_Prior,
    curr.Total_Employment as Emp_Curr,
    (prev.Total_Employment - curr.Total_Employment)
      / prev.Total_Employment    as Job_Loss_Pct format=percent8.2,
    prev.AI_Postings_By_Sector          as AI_Postings_Prior,
    prev.AI_Postings_By_Sector
      / prev.Total_Employment    as AI_Intensity format=8.4
  from bls_naics_merged as curr
  inner join bls_naics_merged as prev
    on curr.NAICS = prev.NAICS
   and curr.Year  = prev.Year + 1
  ;
quit;

proc sql;
  create table naics_analysis2 as
  select
    A.*,
    B.Total_Employment as Industry_Size,
    B.Avg_Median_Wage  as Avg_Wage
  from naics_analysis        as A
  left join bls_naics_merged as B
    on A.NAICS     = B.NAICS
   and A.Year_Curr = B.Year
  ;
quit;

proc means data=naics_analysis2 noprint;
  var AI_Intensity Emp_Prior Avg_Wage;
  output out=_means_ mean=mu_AI mu_Emp mu_Wage;
run;

data naics_centered;
  if _n_=1 then set _means_;
  set naics_analysis2;
  cAI   = AI_Intensity - mu_AI;
  cEmp  = Emp_Prior    - mu_Emp;
  cWage = Avg_Wage     - mu_Wage;
  cAI1000 = cAI * 1000;
  Intx_Emp   = cAI1000 * cEmp;
  Intx_Wage  = cAI1000 * cWage;
  keep NAICS Year_Curr Job_Loss_Pct
       cAI1000 cEmp cWage Intx_Emp Intx_Wage;
run;

proc print data=naics_centered noobs;
  title "AI intensity vs. job-loss inputs, by NAICS sector-year (centered)";
run;
