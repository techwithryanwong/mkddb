# C# — ADO.NET example (talks to `mkddb serve`)

Uses the `MySqlConnector` NuGet package.

## Setup & run

```bash
cd examples/csharp
dotnet run
```

The first run restores the `MySqlConnector` package automatically.

## Files

- `CSharpExample.csproj` — project targeting .NET 8.
- `Program.cs` — connect, create table, insert, query, transaction.
