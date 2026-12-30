import java.sql.*;

public class Main {
    static final String URL  = "jdbc:mysql://127.0.0.1:3306/demo?useSSL=false&allowPublicKeyRetrieval=true";
    static final String USER = "root";
    static final String PASS = "";

    public static void main(String[] args) throws Exception {
        try (Connection cnx = DriverManager.getConnection(URL, USER, PASS)) {
            // 1) Schema
            try (Statement st = cnx.createStatement()) {
                st.execute("""
                    CREATE TABLE IF NOT EXISTS users (
                      id    BIGINT PRIMARY KEY AUTO_INCREMENT,
                      name  CHAR(32) NOT NULL,
                      age   INT,
                      score DOUBLE
                    )
                """);
            }

            // 2) Insert (parameterized)
            try (PreparedStatement ps = cnx.prepareStatement(
                    "INSERT INTO users (name, age, score) VALUES (?, ?, ?)")) {
                Object[][] data = { {"alice", 30, 9.5}, {"bob", 25, 7.0} };
                for (Object[] r : data) {
                    ps.setString(1, (String) r[0]);
                    ps.setInt(2, (Integer) r[1]);
                    ps.setDouble(3, (Double) r[2]);
                    ps.addBatch();
                }
                int[] n = ps.executeBatch();
                // autocommit is on by default; commit() is only needed in a transaction
                System.out.println("inserted " + n.length + " rows");
            }

            // 3) Query
            try (Statement st = cnx.createStatement();
                 ResultSet rs = st.executeQuery(
                     "SELECT id, name, age, score FROM users ORDER BY id")) {
                while (rs.next()) {
                    System.out.println(rs.getLong("id") + " " +
                        rs.getString("name") + " " + rs.getInt("age") + " " +
                        rs.getDouble("score"));
                }
            }

            // 4) Single-row lookup
            try (PreparedStatement ps = cnx.prepareStatement(
                    "SELECT name, age FROM users WHERE id = ?")) {
                ps.setLong(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) System.out.println("user #1: " +
                        rs.getString("name") + " " + rs.getInt("age"));
                }
            }

            // 5) Transaction
            cnx.setAutoCommit(false);
            try (PreparedStatement up = cnx.prepareStatement(
                    "UPDATE users SET age = age + 1 WHERE name = ?");
                 PreparedStatement del = cnx.prepareStatement(
                    "DELETE FROM users WHERE name = ?")) {
                up.setString(1, "alice"); up.executeUpdate();
                del.setString(1, "bob"); del.executeUpdate();
                cnx.commit();
            } catch (Exception e) {
                cnx.rollback();
                throw e;
            }
            try (Statement st = cnx.createStatement();
                 ResultSet rs = st.executeQuery("SELECT * FROM users")) {
                while (rs.next()) System.out.println("after tx: " + rs.getString("name"));
            }
        }
    }
}
