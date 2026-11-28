CREATE TABLE accounts (
  account_id  INT PRIMARY KEY,
  owner_name  TEXT NOT NULL,
  address     TEXT,
  status      TEXT NOT NULL,
  updated_at  TIMESTAMPTZ DEFAULT now()
);
ALTER TABLE accounts REPLICA IDENTITY FULL;   -- в событиях будет before
INSERT INTO accounts VALUES
 (1,'Иванов И.','Москва, Ленина 1','active',now()),
 (2,'Петрова А.','Казань, Мира 5','active',now());
