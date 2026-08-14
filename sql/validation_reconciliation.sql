-- Bronze row counts

SELECT 'bronze.departments_raw' AS table_name, COUNT(*) AS row_count FROM bronze.departments_raw
UNION ALL
SELECT 'bronze.jobs_raw', COUNT(*) FROM bronze.jobs_raw
UNION ALL
SELECT 'bronze.hired_employees_raw', COUNT(*) FROM bronze.hired_employees_raw;

-- Silver row counts (valid records only)

SELECT 'silver.departments' AS table_name, COUNT(*) AS row_count FROM silver.departments
UNION ALL
SELECT 'silver.jobs', COUNT(*) FROM silver.jobs
UNION ALL
SELECT 'silver.hired_employees', COUNT(*) FROM silver.hired_employees;

-- Rejected records, broken down by source table and reason

SELECT table_name, rejection_reason, COUNT(*) AS row_count
FROM silver.rejected_records
GROUP BY table_name, rejection_reason
ORDER BY table_name, row_count DESC;

-- Gold row counts

SELECT 'gold.hires_by_department_job_quarter_2021' AS table_name, COUNT(*) AS row_count
FROM gold.hires_by_department_job_quarter_2021
UNION ALL
SELECT 'gold.departments_above_average_hiring_2021', COUNT(*)
FROM gold.departments_above_average_hiring_2021;

-- Reconciliation: every Bronze row must land as either Silver-valid or rejected, per domain.
-- reconciled = true means bronze_count = silver_valid_count + rejected_count exactly.

SELECT
  'departments' AS domain,
  (SELECT COUNT(*) FROM bronze.departments_raw) AS bronze_count,
  (SELECT COUNT(*) FROM silver.departments) AS silver_valid_count,
  (SELECT COUNT(*) FROM silver.rejected_records WHERE table_name = 'silver.departments') AS rejected_count,
  (SELECT COUNT(*) FROM bronze.departments_raw)
    = (SELECT COUNT(*) FROM silver.departments)
      + (SELECT COUNT(*) FROM silver.rejected_records WHERE table_name = 'silver.departments')
    AS reconciled
UNION ALL
SELECT
  'jobs',
  (SELECT COUNT(*) FROM bronze.jobs_raw),
  (SELECT COUNT(*) FROM silver.jobs),
  (SELECT COUNT(*) FROM silver.rejected_records WHERE table_name = 'silver.jobs'),
  (SELECT COUNT(*) FROM bronze.jobs_raw)
    = (SELECT COUNT(*) FROM silver.jobs)
      + (SELECT COUNT(*) FROM silver.rejected_records WHERE table_name = 'silver.jobs')
UNION ALL
SELECT
  'hired_employees',
  (SELECT COUNT(*) FROM bronze.hired_employees_raw),
  (SELECT COUNT(*) FROM silver.hired_employees),
  (SELECT COUNT(*) FROM silver.rejected_records WHERE table_name = 'silver.hired_employees'),
  (SELECT COUNT(*) FROM bronze.hired_employees_raw)
    = (SELECT COUNT(*) FROM silver.hired_employees)
      + (SELECT COUNT(*) FROM silver.rejected_records WHERE table_name = 'silver.hired_employees');

-- Duplicate check: no domain's Silver table should have duplicate ids after dedup.
-- An empty result set means the check passes.

SELECT 'silver.departments' AS table_name, id, COUNT(*) AS occurrences
FROM silver.departments GROUP BY id HAVING COUNT(*) > 1
UNION ALL
SELECT 'silver.jobs', id, COUNT(*)
FROM silver.jobs GROUP BY id HAVING COUNT(*) > 1
UNION ALL
SELECT 'silver.hired_employees', id, COUNT(*)
FROM silver.hired_employees GROUP BY id HAVING COUNT(*) > 1;
