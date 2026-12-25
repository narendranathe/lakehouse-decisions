-- One obligation per merchant and renewal date. A notice supersedes the plan.
-- A matching debit moves the same obligation from reserve to posted spending.
WITH cycles AS (
  SELECT merchant, due,
         coalesce(arg_max(cents, seen) FILTER (WHERE kind = 'notice'),
                  max(cents) FILTER (WHERE kind = 'plan')) AS expected,
         sum(cents) FILTER (WHERE kind = 'charge') AS posted
  FROM events
  GROUP BY merchant, due
)
SELECT coalesce(sum(posted), 0) AS posted_cents,
       coalesce(sum(expected) FILTER (WHERE posted IS NULL), 0) AS reserved_cents
FROM cycles
