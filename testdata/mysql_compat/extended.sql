-- mkddb extended MySQL compatibility corpus: DML/DDL/errors/collations/transactions/wire parity.
-- Schema/seed: testdata/mysql_compat/seed.sql. Stateful statements execute in order on a single connection per engine.
-- category: dml (30)
DROP TABLE IF EXISTS ext_child
DROP TABLE IF EXISTS ext_parent
DROP TABLE IF EXISTS ext_parent2
DROP TABLE IF EXISTS ext_child2
CREATE TABLE ext_parent (id VARCHAR(8) PRIMARY KEY, name VARCHAR(16), v INT, d DECIMAL(18,2), j VARCHAR(64))
CREATE TABLE ext_child (id INT PRIMARY KEY, pid VARCHAR(8), note VARCHAR(16), CONSTRAINT fk_ext_child FOREIGN KEY (pid) REFERENCES ext_parent(id) ON DELETE CASCADE ON UPDATE CASCADE)
CREATE TABLE ext_parent2 (id VARCHAR(8) PRIMARY KEY, name VARCHAR(16))
CREATE TABLE ext_child2 (id INT PRIMARY KEY, pid VARCHAR(8) DEFAULT 'keep', CONSTRAINT fk_ext_child2 FOREIGN KEY (pid) REFERENCES ext_parent2(id) ON DELETE SET DEFAULT ON UPDATE CASCADE)
INSERT INTO ext_parent VALUES ('p1','alpha',10,1.25,'{"a":1}'),('p2','beta',20,2.50,'{"a":2}')
INSERT INTO ext_child VALUES (1,'p1','c1'),(2,'p1','c2'),(3,'p2','c3')
SELECT id,name,v,d FROM ext_parent ORDER BY id
INSERT INTO ext_parent (id,name,v,d) VALUES ('p3','gamma',30,3.75) ON DUPLICATE KEY UPDATE v=v+1
INSERT INTO ext_parent (id,name,v,d) VALUES ('p1','dup',99,9.99) ON DUPLICATE KEY UPDATE v=v+5
SELECT id,name,v FROM ext_parent ORDER BY id
UPDATE ext_parent SET v=v+1 WHERE id='p2'
SELECT id,v FROM ext_parent ORDER BY id
SELECT id, d / 3 AS q FROM ext_parent ORDER BY id
SELECT id, ROUND(d / 3, 4) AS q, ROUND(d,1) AS r FROM ext_parent ORDER BY id
SELECT CAST(1.00 AS DECIMAL(10,2)) / 3 AS q, CAST(5.5 AS DECIMAL(10,1)) MOD 2 AS m
DELETE FROM ext_parent WHERE id='p1'
SELECT COUNT(*) FROM ext_parent
SELECT id,pid,note FROM ext_child ORDER BY id
UPDATE ext_parent SET id='p9' WHERE id='p2'
SELECT id,pid FROM ext_child ORDER BY id
INSERT INTO ext_child2 VALUES (1,'keep'),(2,'gone')
INSERT INTO ext_parent2 VALUES ('keep','keeprow'),('gone','gonerow')
DELETE FROM ext_parent2 WHERE id='gone'
SELECT id,pid FROM ext_child2 ORDER BY id
INSERT INTO ext_parent2 VALUES ('new','newrow')
UPDATE ext_parent2 SET id='kept' WHERE id='keep'
DELETE FROM ext_parent2 WHERE id='kept'
SELECT id FROM ext_parent2 ORDER BY id
DELETE FROM ext_parent2 WHERE id='new'
SELECT COUNT(*) FROM ext_parent2
SELECT JSON_EXTRACT(j,'$.a') AS ja, JSON_SET(j,'$.b',2) AS js FROM ext_parent WHERE id='p3'
SELECT COALESCE(SUM(v),0) AS sv, COUNT(*) AS cnt FROM ext_parent
DELETE FROM ext_child WHERE note='c3'
SELECT COUNT(*) FROM ext_child
DELETE FROM ext_parent WHERE id='p9'
SELECT COUNT(*) FROM ext_parent
-- category: ddl (25)
DROP TABLE IF EXISTS ext_ddl
DROP TABLE IF EXISTS ext_ddl2
DROP TABLE IF EXISTS ext_part
DROP TABLE IF EXISTS ext_sub
DROP VIEW IF EXISTS ext_v
DROP TABLE IF EXISTS ext_like
CREATE TABLE ext_ddl (id INT PRIMARY KEY, a VARCHAR(8), v INT, CONSTRAINT chk_ddl_v CHECK (v >= 0)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci
INSERT INTO ext_ddl VALUES (1,'aa',10),(2,'bb',20)
ALTER TABLE ext_ddl ADD COLUMN b INT DEFAULT 5
ALTER TABLE ext_ddl MODIFY COLUMN a VARCHAR(16) NOT NULL
ALTER TABLE ext_ddl CHANGE COLUMN b c INT DEFAULT 7
ALTER TABLE ext_ddl RENAME COLUMN c TO cc
INSERT INTO ext_ddl (id,a,cc) VALUES (3,'cc',33)
SELECT id,a,cc FROM ext_ddl ORDER BY id
ALTER TABLE ext_ddl ADD INDEX idx_ddl_a (a)
ALTER TABLE ext_ddl RENAME INDEX idx_ddl_a TO idx_ddl_a2
ALTER TABLE ext_ddl DROP INDEX idx_ddl_a2
ALTER TABLE ext_ddl ADD COLUMN d VARCHAR(8) CHARACTER SET latin1 COLLATE latin1_bin
ALTER TABLE ext_ddl CONVERT TO CHARACTER SET ascii COLLATE ascii_general_ci
SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME='ext_ddl' ORDER BY ORDINAL_POSITION
SELECT CONSTRAINT_NAME, CONSTRAINT_TYPE FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_NAME='ext_ddl' ORDER BY CONSTRAINT_NAME
SELECT CONSTRAINT_NAME, UPDATE_RULE, DELETE_RULE, REFERENCED_TABLE_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE TABLE_NAME='ext_child' ORDER BY CONSTRAINT_NAME
SELECT CONSTRAINT_NAME, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_NAME IN ('ext_child','ext_parent') ORDER BY TABLE_NAME, CONSTRAINT_NAME, ORDINAL_POSITION
CREATE TABLE ext_like LIKE ext_ddl
ALTER TABLE ext_like DROP COLUMN d
ALTER TABLE ext_like DROP COLUMN cc
SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME='ext_like' ORDER BY ORDINAL_POSITION
CREATE VIEW ext_v AS SELECT id, a FROM ext_ddl WHERE id > 0
SELECT id, a FROM ext_v ORDER BY id
CREATE TABLE ext_part (id INT NOT NULL, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))
INSERT INTO ext_part VALUES (1,10),(60,600)
SELECT id FROM ext_part PARTITION(p0) ORDER BY id
ALTER TABLE ext_part ADD PARTITION (PARTITION p2 VALUES LESS THAN (MAXVALUE))
ALTER TABLE ext_part REORGANIZE PARTITION p1 INTO (PARTITION p1a VALUES LESS THAN (50), PARTITION p1b VALUES LESS THAN (100))
ALTER TABLE ext_part DROP PARTITION p1b
ALTER TABLE ext_part REMOVE PARTITIONING
SELECT COUNT(*) FROM ext_part
CREATE TABLE ext_sub (id INT NOT NULL, v INT NOT NULL) PARTITION BY RANGE (id) SUBPARTITION BY HASH (v) SUBPARTITIONS 2 (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))
SELECT TABLE_NAME, PARTITION_NAME, SUBPARTITION_NAME, PARTITION_METHOD, SUBPARTITION_METHOD, PARTITION_DESCRIPTION FROM information_schema.PARTITIONS WHERE TABLE_NAME='ext_sub' ORDER BY PARTITION_ORDINAL_POSITION, SUBPARTITION_ORDINAL_POSITION
SELECT id,v FROM ext_sub PARTITION(p0sp1) ORDER BY id
DROP VIEW ext_v
-- category: errors (35)
SET SESSION sql_mode='STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'
DROP TABLE IF EXISTS ext_err_parent
DROP TABLE IF EXISTS ext_err_child
DROP TABLE IF EXISTS ext_err_chk
DROP TABLE IF EXISTS ext_err_nn
DROP TABLE IF EXISTS ext_err_types
CREATE TABLE ext_err_parent (id VARCHAR(8) PRIMARY KEY, v INT)
CREATE TABLE ext_err_child (id INT PRIMARY KEY, pid VARCHAR(8), CONSTRAINT fk_err_child FOREIGN KEY (pid) REFERENCES ext_err_parent(id) ON DELETE RESTRICT)
CREATE TABLE ext_err_chk (id INT PRIMARY KEY, v INT, CONSTRAINT chk_err_positive CHECK (v > 0))
CREATE TABLE ext_err_nn (id INT PRIMARY KEY, v INT NOT NULL)
CREATE TABLE ext_err_types (id INT PRIMARY KEY, t TINYINT, s VARCHAR(3))
INSERT INTO ext_err_parent VALUES ('a',1)
INSERT INTO ext_err_child VALUES (1,'a')
INSERT INTO ext_err_chk VALUES (1,5)
SELECT * FROM ext_missing_xyz
SELECT no_such FROM ext_err_parent
SELECT * FROM ext_err_parent WHERE no_such=1
SELECT id FROM ext_err_parent WHERE id='a' ORDER BY no_such
SELECT id FROM ext_err_parent a JOIN ext_err_child b ON a.id=b.pid
INSERT INTO ext_err_parent (id,v) VALUES ('x',1,2)
INSERT INTO ext_err_parent VALUES ('a',2)
INSERT INTO ext_err_child VALUES (2,'missing')
DELETE FROM ext_err_parent WHERE id='a'
INSERT INTO ext_err_chk VALUES (2,-5)
INSERT INTO ext_err_nn (id) VALUES (1)
INSERT INTO ext_err_nn VALUES (1,NULL)
INSERT INTO ext_err_types VALUES (1,1,'abcdef')
INSERT INTO ext_err_types VALUES (2,999,1)
INSERT INTO ext_err_types VALUES (3,'abc',1)
SELECT 1/0
CREATE TABLE ext_err_parent (id INT)
DROP TABLE ext_missing_drop
ALTER TABLE ext_err_parent ADD COLUMN v INT
CREATE TABLE ext_bad_coll (id INT) COLLATE utf8mb4_no_such_coll
CREATE TABLE ext_bad_cs (id INT) CHARACTER SET no_such_charset
CREATE TABLE ext_mismatch (id INT) CHARACTER SET latin1 COLLATE utf8mb4_bin
SELECT * FROM ext_err_parent WHERE id='a' AND
SELECT 1 +
DROP TABLE ext_err_parent
DROP TABLE ext_err_child
DROP TABLE ext_err_chk
DROP TABLE ext_err_nn
DROP TABLE ext_err_types
-- category: collations (25)
DROP TABLE IF EXISTS ext_coll
CREATE TABLE ext_coll (id INT PRIMARY KEY, ci VARCHAR(16) COLLATE utf8mb4_general_ci, un VARCHAR(16) COLLATE utf8mb4_unicode_ci, cs VARCHAR(16) COLLATE utf8mb4_0900_as_cs, bin VARCHAR(16) COLLATE utf8mb4_bin, nopad VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, lat VARCHAR(16) CHARACTER SET latin1 COLLATE latin1_swedish_ci, acol VARCHAR(16) CHARACTER SET ascii COLLATE ascii_general_ci)
INSERT INTO ext_coll (id,ci,un,cs,bin,nopad,lat,acol) VALUES (1,'Cafe','Cafe','Cafe','Cafe','Cafe','Cafe','Cafe'),(2,'Café','Café','Café','Café','Café','Café','Cafe'),(3,'cafe','cafe','cafe','cafe','cafe','cafe','cafe'),(4,'xy','xy','xy','xy','xy','xy','xy'),(5,'xy ','xy ','xy ','xy ','xy ','xy ','xy ')
SELECT id FROM ext_coll WHERE ci='cafe' ORDER BY id
SELECT id FROM ext_coll WHERE un='cafe' ORDER BY id
SELECT id FROM ext_coll WHERE cs='Cafe' ORDER BY id
SELECT id FROM ext_coll WHERE bin='Cafe' ORDER BY id
SELECT id FROM ext_coll WHERE bin='xy' ORDER BY id
SELECT id FROM ext_coll WHERE nopad='xy' ORDER BY id
SELECT id FROM ext_coll WHERE lat='cafe' ORDER BY id
SELECT id FROM ext_coll WHERE acol='CAFE' ORDER BY id
SELECT id FROM ext_coll WHERE ci LIKE 'caf%' ORDER BY id
SELECT id FROM ext_coll WHERE ci LIKE 'cafe%' ORDER BY id
SELECT id FROM ext_coll WHERE cs LIKE 'Caf%' ORDER BY id
SELECT id FROM ext_coll WHERE bin LIKE 'caf%' ORDER BY id
SELECT id FROM ext_coll WHERE un LIKE 'caf%' ORDER BY id
SELECT id,ci FROM ext_coll ORDER BY ci, id
SELECT id,cs FROM ext_coll ORDER BY cs, id
SELECT id,bin FROM ext_coll ORDER BY bin, id
SELECT DISTINCT ci FROM ext_coll ORDER BY ci
SELECT 'Café' COLLATE utf8mb4_general_ci = 'cafe' AS eq1, 'Café' COLLATE utf8mb4_bin = 'Café' AS eq2, 'Café' COLLATE utf8mb4_0900_as_cs = 'cafe' AS eq3
SELECT CHARSET(ci), COLLATION(ci), CHARSET(lat), COLLATION(lat), CHARSET(acol), COLLATION(acol) FROM ext_coll WHERE id=1
SELECT HEX(CONVERT('café' USING ascii)) AS h1, HEX(CONVERT('café' USING latin1)) AS h2
SELECT COLLATION_NAME, CHARACTER_SET_NAME, ID, IS_DEFAULT, PAD_ATTRIBUTE FROM information_schema.COLLATIONS WHERE COLLATION_NAME IN ('utf8mb4_general_ci','utf8mb4_unicode_ci','utf8mb4_0900_as_cs','utf8mb4_bin','utf8mb4_0900_ai_ci','latin1_swedish_ci','ascii_general_ci') ORDER BY COLLATION_NAME
SELECT CHARACTER_SET_NAME, DEFAULT_COLLATE_NAME, MAXLEN FROM information_schema.CHARACTER_SETS WHERE CHARACTER_SET_NAME IN ('utf8mb4','latin1','ascii','binary') ORDER BY CHARACTER_SET_NAME
SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci
SELECT @@character_set_connection, @@collation_connection
SET NAMES latin1 COLLATE latin1_swedish_ci
SELECT @@character_set_connection, @@collation_connection
SET NAMES utf8mb4 COLLATE utf8mb4_general_ci
-- category: transactions (20)
SET SESSION sql_mode='STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'
DROP TABLE IF EXISTS ext_tx
CREATE TABLE ext_tx (id INT PRIMARY KEY, v INT)
INSERT INTO ext_tx VALUES (1,10),(2,20)
BEGIN
INSERT INTO ext_tx VALUES (3,30)
SELECT id,v FROM ext_tx ORDER BY id
ROLLBACK
SELECT id,v FROM ext_tx ORDER BY id
START TRANSACTION
UPDATE ext_tx SET v=v+5 WHERE id=1
SAVEPOINT sp1
UPDATE ext_tx SET v=v+5 WHERE id=2
ROLLBACK TO SAVEPOINT sp1
SELECT id,v FROM ext_tx ORDER BY id
RELEASE SAVEPOINT sp1
COMMIT
SELECT id,v FROM ext_tx ORDER BY id
START TRANSACTION
DELETE FROM ext_tx WHERE id=2
ROLLBACK
SELECT id,v FROM ext_tx ORDER BY id
BEGIN
INSERT INTO ext_tx VALUES (4,40)
COMMIT
SELECT COUNT(*) FROM ext_tx
SELECT @@autocommit
START TRANSACTION
SELECT id FROM ext_tx ORDER BY id
COMMIT
DROP TABLE ext_tx
-- category: wire (25)
SET SESSION sql_mode='STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ZERO_DATE,NO_ZERO_IN_DATE,NO_ENGINE_SUBSTITUTION'
SELECT @@sql_mode
DROP TABLE IF EXISTS ext_warn
CREATE TABLE ext_warn (id INT PRIMARY KEY, i TINYINT, s VARCHAR(3), d INT)
SET SESSION sql_mode=''
INSERT INTO ext_warn (id,i,s,d) VALUES (1,999,'abcdef','12abc')
SELECT @@warning_count
SHOW WARNINGS
SELECT id,i,s,d FROM ext_warn ORDER BY id
UPDATE ext_warn SET i=999 WHERE id=1
SHOW WARNINGS
INSERT INTO ext_warn (id,i,s,d) VALUES (2,1,'a',1)
UPDATE ext_warn SET i=999 WHERE id=999
SELECT ROW_COUNT() AS rc
SHOW WARNINGS
SET SESSION sql_mode='STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'
INSERT INTO ext_warn (id,i,s,d) VALUES (1,2,'b',2)
SELECT 1 AS a, 'x' AS b, NULL AS c
SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci
SET NAMES utf8mb4 COLLATE utf8mb4_general_ci
SELECT CAST('12.34' AS DECIMAL(10,2)) AS d, CAST(1.5 AS SIGNED) AS si
SELECT JSON_EXTRACT('{"a":1,"b":[2,3]}','$.b[1]') AS j
SELECT JSON_SET('{}','$.a','1','$.b',2) AS j
SELECT JSON_SET('{}','$.a',JSON_OBJECT('x',1)) AS j
SELECT JSON_ARRAY(1,'x',NULL) AS j
SELECT JSON_UNQUOTE(JSON_EXTRACT('{"a":"hello"}','$.a')) AS j
SELECT SUBSTRING('abcdef',2,3) AS s1, INSTR('abcdef','cd') AS s2, LENGTH('café') AS s3
SELECT DATE_FORMAT('2024-01-02 03:04:05','%Y-%m-%d %H:%i:%s') AS d1, WEEK('2024-01-02',1) AS w1, DATE_ADD('2024-01-31', INTERVAL 1 MONTH) AS d2
SELECT 0.1+0.2 AS f1
DROP TABLE ext_warn
-- category: dml
DROP TABLE IF EXISTS ext_var_types
CREATE TABLE ext_var_types (id INT PRIMARY KEY, tt TINYTEXT, tx TEXT, bl BLOB, js JSON, en ENUM('a','b','c'), st SET('x','y','z'), geo POINT)
INSERT INTO ext_var_types VALUES (1, 'short', 'a longer text value that spills beyond fourteeen bytes', X'00ff102030405060708090', '{"b":2,"a":1}', 'a', 'z,x', ST_GeomFromText('POINT(1 2)'))
INSERT INTO ext_var_types (id, tt, tx, bl, js, en, st, geo) VALUES (2, 'tiny2', REPEAT('q', 200), X'deadbeef', '[1,2,3]', 2, 5, ST_GeomFromText('POINT(3 4)'))
SELECT id, tt, LENGTH(tx) AS ltx, HEX(bl) AS hbl, js, en, st, ST_AsText(geo) AS wkt FROM ext_var_types ORDER BY id
SELECT JSON_EXTRACT(js, '$.a') AS ja, JSON_TYPE(js) AS jt FROM ext_var_types WHERE id = 1
SELECT en FROM ext_var_types WHERE id = 2
UPDATE ext_var_types SET tx = REPEAT('u', 100), st = 'y,z' WHERE id = 1
SELECT LENGTH(tx) AS ltx, st FROM ext_var_types WHERE id = 1
DELETE FROM ext_var_types WHERE id = 2
SELECT COUNT(*) AS cnt FROM ext_var_types
SELECT COUNT(*) FROM ext_var_types WHERE js = CAST('{"a":1,"b":2}' AS JSON)
DROP TABLE ext_var_types
-- category: errors
DROP TABLE IF EXISTS ext_var_err
CREATE TABLE ext_var_err (id INT PRIMARY KEY, tt TINYTEXT, js JSON, en ENUM('a','b'), st SET('x','y'), geo POINT)
INSERT INTO ext_var_err (id, tt) VALUES (1, REPEAT('x', 300))
INSERT INTO ext_var_err (id, js) VALUES (1, 'not json')
INSERT INTO ext_var_err (id, en) VALUES (1, 'zzz')
INSERT INTO ext_var_err (id, st) VALUES (1, 'x,zzz')
INSERT INTO ext_var_err (id, geo) VALUES (1, 'LINESTRING(0 0, 1 1)')
INSERT INTO ext_var_err (id, tt, js, en, st, geo) VALUES (1, 'ok', '{"b":2,"a":1}', 'b', 'y,x', ST_GeomFromText('POINT(1 2)'))
SELECT id, tt, js, en, st, ST_AsText(geo) FROM ext_var_err
-- category: ddl
ALTER TABLE ext_var_err MODIFY COLUMN tt TEXT
ALTER TABLE ext_var_err ADD COLUMN note LONGTEXT
UPDATE ext_var_err SET note = REPEAT('n', 100) WHERE id = 1
SELECT LENGTH(tt) AS ltt, LENGTH(note) AS lnote, js, en, st FROM ext_var_err
SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME='ext_var_err' ORDER BY ORDINAL_POSITION
DROP TABLE ext_var_err
