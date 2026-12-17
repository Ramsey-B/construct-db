SELECT 'raw' AS table_name,"partition"."slice" AS slice,content,
  count(*) AS files,sum(record_count) AS physical_records,sum(file_size_in_bytes) AS bytes
FROM lake.dq_1789674708838946000_cohort0."raw$files"
GROUP BY 2,3
UNION ALL
SELECT 'items',"partition"."slice",content,count(*),sum(record_count),sum(file_size_in_bytes)
FROM lake.dq_1789674708838946000_cohort0."items$files"
GROUP BY 2,3
ORDER BY 1,2,3
