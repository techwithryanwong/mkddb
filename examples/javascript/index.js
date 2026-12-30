'use strict';

// JavaScript example: connect to an mkddb (MySQL-wire) server using mysql2.
// Run: node index.js   (requires `mkddb serve` on 127.0.0.1:3306)

const mysql = require('mysql2/promise');

async function main() {
  const conn = await mysql.createConnection({
    host: '127.0.0.1',
    port: 3306,
    user: 'root',
    password: '',
    database: 'demo',
  });

  try {
    // 1) Schema
    await conn.query(`
      CREATE TABLE IF NOT EXISTS users (
        id    BIGINT PRIMARY KEY AUTO_INCREMENT,
        name  CHAR(32) NOT NULL,
        age   INT,
        score DOUBLE
      )
    `);

    // 2) Insert (parameterized)
    const rows = [['alice', 30, 9.5], ['bob', 25, 7.0]];
    for (const r of rows) {
      await conn.query(
        'INSERT INTO users (name, age, score) VALUES (?, ?, ?)', r
      );
    }
    console.log('inserted', rows.length, 'rows');

    // 3) Query
    const [all] = await conn.query(
      'SELECT id, name, age, score FROM users ORDER BY id'
    );
    console.log('rows:', all);

    // 4) Single-row lookup
    const [one] = await conn.query(
      'SELECT name, age FROM users WHERE id = ?', [1]
    );
    console.log('user #1:', one[0]);

    // 5) Transaction
    await conn.beginTransaction();
    try {
      await conn.query(
        'UPDATE users SET age = age + 1 WHERE name = ?', ['alice']
      );
      await conn.query('DELETE FROM users WHERE name = ?', ['bob']);
      await conn.commit();
    } catch (e) {
      await conn.rollback();
      throw e;
    }
    const [after] = await conn.query('SELECT * FROM users');
    console.log('after tx:', after);
  } finally {
    await conn.end();
    console.log('closed');
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
