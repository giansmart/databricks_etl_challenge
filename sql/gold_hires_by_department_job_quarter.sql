-- Metric 1: number of employees hired per department + job, split by quarter, for 2021.
-- INNER JOINs are safe here: department_id/job_id are already validated FKs in Silver.
CREATE OR REPLACE TABLE gold.hires_by_department_job_quarter_2021
USING DELTA AS
SELECT
  d.department,
  j.job,
  COUNT_IF(quarter(he.datetime) = 1) AS Q1,
  COUNT_IF(quarter(he.datetime) = 2) AS Q2,
  COUNT_IF(quarter(he.datetime) = 3) AS Q3,
  COUNT_IF(quarter(he.datetime) = 4) AS Q4
FROM silver.hired_employees he
JOIN silver.departments d ON he.department_id = d.id
JOIN silver.jobs j ON he.job_id = j.id
WHERE year(he.datetime) = 2021
GROUP BY d.department, j.job
ORDER BY d.department ASC, j.job ASC
