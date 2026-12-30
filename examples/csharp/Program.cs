using MySqlConnector;

const string connStr =
    "Server=127.0.0.1;Port=3306;User ID=root;Password=;Database=demo;";

await using var cnx = new MySqlConnection(connStr);
await cnx.OpenAsync();

// 1) Schema
await using (var cmd = new MySqlCommand("""
    CREATE TABLE IF NOT EXISTS users (
      id    BIGINT PRIMARY KEY AUTO_INCREMENT,
      name  CHAR(32) NOT NULL,
      age   INT,
      score DOUBLE
    )
""", cnx))
{
    await cmd.ExecuteNonQueryAsync();
}

// 2) Insert (parameterized)
await using (var cmd = new MySqlCommand(
    "INSERT INTO users (name, age, score) VALUES (@n, @a, @s)", cnx))
{
    foreach (var (n, a, s) in new[] { ("alice", 30, 9.5), ("bob", 25, 7.0) })
    {
        cmd.Parameters.Clear();
        cmd.Parameters.AddWithValue("@n", n);
        cmd.Parameters.AddWithValue("@a", a);
        cmd.Parameters.AddWithValue("@s", s);
        await cmd.ExecuteNonQueryAsync();
    }
    Console.WriteLine("inserted rows");
}

// 3) Query
await using (var cmd = new MySqlCommand(
    "SELECT id, name, age, score FROM users ORDER BY id", cnx))
await using (var r = await cmd.ExecuteReaderAsync())
{
    while (await r.ReadAsync())
        Console.WriteLine($"{r.GetInt64(0)} {r.GetString(1)} {r.GetInt32(2)} {r.GetDouble(3)}");
}

// 4) Single-row lookup
await using (var cmd = new MySqlCommand(
    "SELECT name, age FROM users WHERE id = @id", cnx))
{
    cmd.Parameters.AddWithValue("@id", 1);
    await using var r = await cmd.ExecuteReaderAsync();
    if (await r.ReadAsync())
        Console.WriteLine($"user #1: {r.GetString(0)} {r.GetInt32(1)}");
}

// 5) Transaction
await using var tx = await cnx.BeginTransactionAsync();
try
{
    await using (var up = new MySqlCommand(
        "UPDATE users SET age = age + 1 WHERE name = @n", cnx, (MySqlTransaction)tx))
    {
        up.Parameters.AddWithValue("@n", "alice");
        await up.ExecuteNonQueryAsync();
    }
    await using (var del = new MySqlCommand(
        "DELETE FROM users WHERE name = @n", cnx, (MySqlTransaction)tx))
    {
        del.Parameters.AddWithValue("@n", "bob");
        await del.ExecuteNonQueryAsync();
    }
    await tx.CommitAsync();
}
catch
{
    await tx.RollbackAsync();
    throw;
}

await using (var cmd = new MySqlCommand("SELECT * FROM users", cnx))
await using (var r = await cmd.ExecuteReaderAsync())
{
    while (await r.ReadAsync())
        Console.WriteLine($"after tx: {r.GetString(1)}");
}
