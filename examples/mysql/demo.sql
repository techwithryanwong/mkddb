-- MySQL / mkddb demo. Run with:
--   mysql --protocol=tcp -h 127.0.0.1 -P 3306 -u root --skip-ssl < demo.sql

CREATE TABLE IF NOT EXISTS users (
  id    BIGINT PRIMARY KEY AUTO_INCREMENT,
  name  CHAR(32) NOT NULL,
  age   INT,
  score DOUBLE
);

INSERT INTO users (name, age, score) VALUES
  ('alice', 30, 9.5),
  ('bob',   25, 7.0);

SELECT id, name, age, score FROM users ORDER BY id;

SELECT name, age FROM users WHERE id = 1;

START TRANSACTION;
  UPDATE users SET age = age + 1 WHERE name = 'alice';
  DELETE FROM users WHERE name = 'bob';
COMMIT;

SELECT * FROM users;

-- cleanup (optional)
-- DROP TABLE users;
