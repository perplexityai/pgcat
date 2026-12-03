-- pool: psql_tx
-- PgBouncer test_describe_non_existent_prepared_statement.
\bind_named never_prepared \g
SELECT 'still connected' AS status;
