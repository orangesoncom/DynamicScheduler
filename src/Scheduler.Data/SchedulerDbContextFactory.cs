using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace Scheduler.Data;

/// <summary>
/// Design-time factory for `dotnet ef`. Provider/connection are read from env:
///   SCHEDULER_DB_PROVIDER = Sqlite | Postgres | SqlServer   (default Sqlite)
///   SCHEDULER_DB_CONNECTION = connection string              (default data/scheduler.db for Sqlite)
/// </summary>
public class SchedulerDbContextFactory : IDesignTimeDbContextFactory<SchedulerDbContext>
{
    public SchedulerDbContext CreateDbContext(string[] args)
    {
        var provider = ParseProvider(Environment.GetEnvironmentVariable("SCHEDULER_DB_PROVIDER"));
        var connection = Environment.GetEnvironmentVariable("SCHEDULER_DB_CONNECTION")
                         ?? Path.Combine("data", "scheduler.db");
        return new SchedulerDbContext(DbContextConfigurator.BuildOptions(provider, connection).Options);
    }

    public static DatabaseProvider ParseProvider(string? value) =>
        Enum.TryParse<DatabaseProvider>(value, ignoreCase: true, out var p) ? p : DatabaseProvider.Sqlite;
}

/// <summary>Chooses the EF Core provider from configuration.</summary>
public static class DbContextConfigurator
{
    public static DbContextOptionsBuilder Configure(
        DbContextOptionsBuilder builder, DatabaseProvider provider, string connectionString)
    {
        switch (provider)
        {
            case DatabaseProvider.Postgres:
                builder.UseNpgsql(connectionString);
                break;
            case DatabaseProvider.SqlServer:
                builder.UseSqlServer(connectionString);
                break;
            default:
                // Accept a bare file path for convenience
                var sqliteConn = connectionString.Contains('=')
                    ? connectionString
                    : $"Data Source={connectionString}";
                builder.UseSqlite(sqliteConn);
                break;
        }
        return builder;
    }

    public static DbContextOptionsBuilder<SchedulerDbContext> BuildOptions(
        DatabaseProvider provider, string connectionString) =>
        (DbContextOptionsBuilder<SchedulerDbContext>)Configure(
            new DbContextOptionsBuilder<SchedulerDbContext>(), provider, connectionString);
}
