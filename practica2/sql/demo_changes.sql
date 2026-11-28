-- выполнять по одному с паузой 15 сек, чтобы получились разные версии
UPDATE accounts SET address='Тверь, Садовая 7'   WHERE account_id=1;   -- переезд
UPDATE accounts SET owner_name='Сидоров П.'      WHERE account_id=1;   -- смена владельца
UPDATE accounts SET status='closed'              WHERE account_id=2;   -- смена статуса
INSERT INTO accounts VALUES (3,'Орлов К.','Сочи, Курортная 2','active',now());
DELETE FROM accounts WHERE account_id=3;                                -- удаление
