-- View every historical version
SELECT *
FROM dim_customer
ORDER BY customer_id, valid_from;

-- Show only the current customer records
SELECT *
FROM dim_customer
WHERE is_current = TRUE;

-- Show the history of one customer
SELECT *
FROM dim_customer
WHERE customer_id = 1
ORDER BY valid_from;
