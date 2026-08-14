-- Metric 2: departments that hired more employees in 2021 than the average number of
-- employees hired per department. The average is computed only over departments with at
-- least one 2021 hire (a department with zero hires has no "hired count" to average in).
CREATE OR REPLACE TABLE gold.departments_above_average_hiring_2021
USING DELTA AS
WITH hires_2021 AS (
  SELECT d.id, d.department, COUNT(*) AS hired
  FROM silver.hired_employees he
  JOIN silver.departments d ON he.department_id = d.id
  WHERE year(he.datetime) = 2021
  GROUP BY d.id, d.department
)
SELECT id, department, hired
FROM hires_2021
WHERE hired > (SELECT AVG(hired) FROM hires_2021)
ORDER BY hired DESC
