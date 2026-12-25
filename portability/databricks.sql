-- Synthetic return events. first_seen is the first Delta version containing the row.
WITH events AS (
    SELECT * FROM VALUES
        (0, 'A17', 1, 'shipped', 0),
        (0, 'A17', 2, 'return_requested', 0),
        (0, 'A17', 3, 'received', 0),
        (0, 'A17', 4, 'inspection_passed', 0),
        (0, 'B42', 1, 'shipped', 0),
        (0, 'B42', 2, 'return_requested', 0),
        (0, 'B42', 3, 'inspection_passed', 0),
        (0, 'B42', 4, 'received', 0),
        (1, 'A17', 5, 'refund_issued', 8400),
        (2, 'B42', 7, 'inspection_passed', 0),
        (2, 'B42', 8, 'refund_issued', 8400)
    AS e(first_seen, order_id, tick, kind, refund_cents)
), versions AS (
    SELECT * FROM VALUES (0, 8, 1, 0, 0), (1, 9, 1, 1, 8400), (2, 11, 0, 2, 16800)
    AS v(ver, want_events, want_pending, want_refunded, want_cents)
), per_order AS (
    SELECT v.ver, e.order_id,
        MAX(CASE WHEN kind='received' THEN tick END) AS receipt,
        MAX(CASE WHEN kind='inspection_passed' THEN tick END) AS passed,
        MAX(CASE WHEN kind='inspection_failed' THEN tick END) AS failed,
        COUNT(*) AS num_events, SUM(refund_cents) AS cents
    FROM versions v JOIN events e ON e.first_seen <= v.ver
    GROUP BY v.ver, e.order_id
), totals AS (
    SELECT ver, COUNT(*) AS orders, SUM(num_events) AS event_count,
        SUM(CASE WHEN receipt IS NOT NULL AND
            (passed IS NULL OR passed < receipt OR failed > passed)
            THEN 1 ELSE 0 END) AS needs_inspection,
        SUM(CASE WHEN cents > 0 THEN 1 ELSE 0 END) AS refunded,
        SUM(cents) AS refunded_cents
    FROM per_order GROUP BY ver
), checks AS (
    SELECT v.ver, orders, event_count, needs_inspection, refunded, refunded_cents,
        orders=2 AND event_count=want_events AND needs_inspection=want_pending
            AND refunded=want_refunded AND refunded_cents=want_cents AS matches_fixture
    FROM versions v LEFT JOIN totals t ON t.ver=v.ver
)
SELECT ver, orders, event_count, needs_inspection, refunded, refunded_cents,
    assert_true(matches_fixture, 'Refund metric mismatch') AS assertion
FROM checks ORDER BY ver;
