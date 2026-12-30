"""Python example: embedded SQLite using only the standard library (no server, no pip)."""

import sqlite3
import os

DB = os.path.join(os.path.dirname(__file__), "demo.db")

def main():
    conn = sqlite3.connect(DB)
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
              id    INTEGER PRIMARY KEY AUTOINCREMENT,
              name  TEXT    NOT NULL,
              age   INTEGER,
              score REAL
            )
        """)
        conn.executemany(
            "INSERT INTO users (name, age, score) VALUES (?, ?, ?)",
            [("alice", 30, 9.5), ("bob", 25, 7.0)],
        )
        conn.commit()

        for r in conn.execute("SELECT id, name, age, score FROM users ORDER BY id"):
            print(r)

        print("user #1:", conn.execute(
            "SELECT name, age FROM users WHERE id = ?", (1,)).fetchone())

        with conn:  # transaction
            conn.execute("UPDATE users SET age = age + 1 WHERE name = ?", ("alice",))
            conn.execute("DELETE FROM users WHERE name = ?", ("bob",))
        print("after tx:", conn.execute("SELECT * FROM users").fetchall())
    finally:
        conn.close()

if __name__ == "__main__":
    main()
