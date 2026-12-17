-- docker compose exec -T postgres psql -U airflow -d traindb < scripts/quality_report.sql
\pset footer off
\echo '1. Rows, and the commit that loaded them'
SELECT count(*) AS rows, obj_description('public.clean_data_transactions'::regclass) AS loaded_by
FROM clean_data_transactions;
\echo '2. Every count below must be 0'
SELECT (SELECT count(*) FROM (SELECT 1 FROM clean_data_transactions
                              GROUP BY store_id, product_id, date HAVING count(*) > 1) d) AS duplicate_keys,
       count(*) FILTER (WHERE num_nulls(store_id, store_location, product_category, product_id,
                                        mrp, cp, discount, sp, date) > 0)               AS rows_with_null,
       count(*) FILTER (WHERE store_location !~ '^[A-Za-z]+( [A-Za-z]+)*$')             AS dirty_locations,
       count(*) FILTER (WHERE product_id NOT BETWEEN 10000000 AND 99999999)             AS bad_product_ids,
       count(*) FILTER (WHERE abs(mrp - discount - sp) > 0.01)                          AS wrong_prices
FROM clean_data_transactions;
\echo '3. Locations'
SELECT store_location, count(DISTINCT store_id) AS stores, count(*) AS rows, sum(sp) AS sales
FROM clean_data_transactions GROUP BY store_location ORDER BY store_location;
\echo '4. Fingerprint of the whole content: equal before and after a rerun'
SELECT md5(string_agg(t::text, '|' ORDER BY store_id, product_id, date)) AS content_md5
FROM clean_data_transactions t;
