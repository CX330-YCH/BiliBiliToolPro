using BlazingQuartz.Core.History;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using Ray.BiliBiliTool.Domain;
using Ray.BiliBiliTool.Infrastructure.EF;
using Xunit;

namespace Ray.BiliBiliTool.Web.IntegrationTests;

public class ExecutionLogRetentionTests
{
    [Fact]
    public async Task DeleteLogsByDays_SqliteMapping_DeletesOnlyExpiredRecords()
    {
        var path = Path.Combine(
            Path.GetTempPath(),
            $"bilitool-log-retention-{Guid.NewGuid():N}.db"
        );
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>
                {
                    ["ConnectionStrings:Sqlite"] = $"Data Source={path}",
                }
            )
            .Build();
        try
        {
            await using var db = new BiliDbContext(config);
            await db.Database.EnsureCreatedAsync();
            db.ExecutionLogs.AddRange(
                new ExecutionLog
                {
                    RunInstanceId = "expired",
                    DateAddedUtc = DateTimeOffset.UtcNow.AddDays(-40),
                },
                new ExecutionLog
                {
                    RunInstanceId = "recent",
                    DateAddedUtc = DateTimeOffset.UtcNow.AddDays(-1),
                }
            );
            await db.SaveChangesAsync();
            var store = new ExecutionLogStore(
                NullLogger<ExecutionLogStore>.Instance,
                db,
                new BaseExecutionLogRawSqlProvider()
            );

            Assert.Equal(1, await store.DeleteLogsByDays(7));
            Assert.Equal(
                "recent",
                Assert.Single(await db.ExecutionLogs.AsNoTracking().ToListAsync()).RunInstanceId
            );
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }
}
