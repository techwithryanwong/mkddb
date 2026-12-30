"""Python example: connect to an mkddb (MySQL-wire) server using mysql-connector-python."""

import mysql.connector

DSN = {
    "host": "127.0.0.1",
    "port": 3306,
    "user": "root",
    "password": "",
    "database": "demo",
}

def main():
    cnx = mysql.connector.connect(**DSN)
    try:
        cur = cnx.cursor()

        # 1) Schema
        cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
              id    BIGINT PRIMARY KEY AUTO_INCREMENT,
              name  CHAR(32) NOT NULL,
              age   INT,
              score DOUBLE
            )
        """)

        # 2) Insert (parameterized)
        rows = [("alice", 30, 9.5), ("bob", 25, 7.0)]
        cur.executemany(
            "INSERT INTO users (name, age, score) VALUES (%s, %s, %s)", rows
        )
        cnx.commit()
        print("inserted", cur.rowcount, "rows")

        # 3) Query
        cur.execute("SELECT id, name, age, score FROM users ORDER BY id")
        for r in cur.fetchall():
            print(r)

        # 4) Single-row lookup
        cur.execute("SELECT name, age FROM users WHERE id = %s", (1,))
        print("user #1:", cur.fetchone())

        # 5) Transaction
        try:
            cur.execute("UPDATE users SET age = age + 1 WHERE name = %s", ("alice",))
            cur.execute("DELETE FROM users WHERE name = %s", ("bob",))
            cnx.commit()
        except Exception:
            cnx.rollback()
            raise
        cur.execute("SELECT * FROM users")
        print("after tx:", cur.fetchall())
    finally:
        cnx.close()

if __name__ == "__main__":
    main()
