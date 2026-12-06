-- Execute ONE stage at a time. Verify Bronze, refresh Silver/dbt, then continue.
-- Stage 1: price update; source has 3 rows, minimum active price is 9000.
UPDATE price_offers SET price=9000 WHERE offer_id='OF-001';
SELECT * FROM price_offers ORDER BY offer_id;
-- Expected: OF-001/9000/active, OF-002/12000/active, OF-003/14000/active.

-- Stage 2: stop selling; the row remains, op=u, minimum active price is 12000.
UPDATE price_offers SET status='stopped' WHERE offer_id='OF-001';
SELECT * FROM price_offers ORDER BY offer_id;
-- Expected: OF-001/9000/stopped, OF-002/12000/active, OF-003/14000/active.

-- Stage 3: delete the current minimum offer; op=d, minimum becomes 14000.
DELETE FROM price_offers WHERE offer_id='OF-002';
SELECT * FROM price_offers ORDER BY offer_id;
-- Expected: OF-001/9000/stopped, OF-003/14000/active (2 source rows).
