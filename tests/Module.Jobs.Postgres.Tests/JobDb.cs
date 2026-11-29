using Module.Jobs.Postgres;

using Npgsql;

namespace Module.Jobs.Postgres.Tests;

/// <summary>
/// A PostgreSQL database with the job table applied. Set <c>MODULE_JOBS_TEST_PG</c> to a connection string; without it every
/// test in this project is skipped. The table is dropped and recreated once per test run.
/// </summary>
public sealed class JobDb : IAsyncLifetime
{
    public const string EnvConnectionString = "MODULE_JOBS_TEST_PG";

    /// <summary>True when no test database is configured, so the tests skip.</summary>
    public static bool Unavailable => string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(EnvConnectionString));

    private NpgsqlDataSource? _dataSource;

    public NpgsqlDataSource DataSource => _dataSource ?? throw new InvalidOperationException("The test database is not configured.");

    public async ValueTask InitializeAsync()
    {
        if (Unavailable)
            return;
        _dataSource = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(EnvConnectionString)!);
        await using var reset = _dataSource.CreateCommand("DROP TABLE IF EXISTS job");
        await reset.ExecuteNonQueryAsync();
        var assembly = typeof(PostgresJobStore).Assembly;
        await using var stream = assembly.GetManifestResourceStream("0001_job.sql")
            ?? throw new InvalidOperationException("The job table migration is not embedded in Module.Jobs.Postgres.");
        using var reader = new StreamReader(stream);
        await using var cmd = _dataSource.CreateCommand(await reader.ReadToEndAsync());
        await cmd.ExecuteNonQueryAsync();
    }

    public async ValueTask DisposeAsync()
    {
        if (_dataSource is not null)
            await _dataSource.DisposeAsync();
    }
}
