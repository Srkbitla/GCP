
CREATE TABLE insurance.claims_curated
PARTITION BY claim_date
CLUSTER BY customer_id AS

SELECT
    c.customer_id,
    c.customer_name,
    cl.claim_id,
    cl.claim_amount,
    cl.claim_status
FROM insurance.customers c
JOIN insurance.claims cl
ON c.customer_id = cl.customer_id;
