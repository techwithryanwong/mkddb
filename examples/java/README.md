# Java — JDBC example (talks to `mkddb serve`)

Uses MySQL Connector/J over JDBC.

## Setup

Download the MySQL Connector/J jar (e.g. `mysql-connector-j-8.x.x.jar`) and place it in
`examples/java/lib/`, or adjust `CLASSPATH` in `build.sh`.

## Build & run

```bash
cd examples/java
./build.sh
java -cp 'out:mysql-connector-j-*.jar' Main
```

## Files

- `Main.java` — connect, create table, insert, query, transaction.
- `build.sh` — compile helper.
