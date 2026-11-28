-- docker compose exec trino trino
SELECT * FROM lakehouse.dwh.dim_account_scd2 ORDER BY account_id, valid_from;

-- «кто был владельцем счёта 1 на заданную дату» (подставь время между изменениями)
SELECT owner_name, address, status
FROM lakehouse.dwh.dim_account_scd2
WHERE account_id = 1
  AND TIMESTAMP '2026-11-28 12:00:00' >= valid_from
  AND (valid_to IS NULL OR TIMESTAMP '2026-11-28 12:00:00' < valid_to);
