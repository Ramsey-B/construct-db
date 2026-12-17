-- Read-only audit of the last published pair from the original OOM fixture.
-- Expected: [8323,253,"316.25",0,0,0]. Does not inspect latest-table state
-- as a substitute for publication, authorize replay, or resolve pending work.
WITH r AS (
  SELECT * FROM lake.dq_1789601435646708000_cohort6.raw
  FOR VERSION AS OF 3009178056355800351 WHERE tenant='a'
), i AS (
  SELECT * FROM lake.dq_1789601435646708000_cohort6.items
  FOR VERSION AS OF 6241341379440818309 WHERE tenant='a'
), o AS (
  SELECT * FROM r WHERE slice='owners'
)
SELECT count(DISTINCT r.id), count(i.id),
  CAST(coalesce(sum(i.price),DECIMAL '0.00') AS VARCHAR),
  count_if(r.id IS NULL OR (i.id IS NOT NULL AND
    (r.revision<>i.revision OR r.slice<>i.slice))),
  count_if(r.id='delete'),
  count_if(json_extract_scalar(r.body,'$.kind')='generated' AND o.id IS NULL)
FROM r FULL OUTER JOIN i ON r.tenant=i.tenant AND r.id=i.id
LEFT JOIN o ON r.tenant=o.tenant
  AND json_extract_scalar(r.body,'$.owner')=o.id
  AND json_extract_scalar(r.body,'$.account')=json_extract_scalar(o.body,'$.account')
