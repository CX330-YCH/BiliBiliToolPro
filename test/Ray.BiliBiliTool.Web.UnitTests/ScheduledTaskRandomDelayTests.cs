using Microsoft.Extensions.Configuration;
using Quartz;

namespace Ray.BiliBiliTool.Web.UnitTests;

public class ScheduledTaskRandomDelayTests
{
    [Theory]
    [InlineData("DailyJob", 120)]
    [InlineData("MangaJob", 120)]
    [InlineData("LoginJob", 0)]
    [InlineData("AutoRecoverJob", 0)]
    [InlineData("UnfollowBatchedJob", 0)]
    public void MaxMinutes_DefaultSelection_OnlyDelaysDailyAndManga(string job, int expected)
    {
        var config = Config(120);
        Assert.Equal(expected, ScheduledTaskRandomDelay.MaxMinutes(config, job));
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(121)]
    public void MaxMinutes_InvalidBound_RejectsConfiguration(int minutes) =>
        Assert.Throws<InvalidOperationException>(() =>
            ScheduledTaskRandomDelay.MaxMinutes(Config(minutes), "DailyJob")
        );

    [Fact]
    public void MaxMinutes_Zero_DisablesDelay() =>
        Assert.Equal(0, ScheduledTaskRandomDelay.MaxMinutes(Config(0), "DailyJob"));

    [Theory]
    [InlineData(0)]
    [InlineData(7200)]
    public void CreateDeferredTrigger_BoundaryDelay_UsesExactWindow(int seconds)
    {
        var scheduled = new DateTimeOffset(2026, 12, 9, 9, 0, 0, TimeSpan.FromHours(8));
        var source = TriggerBuilder
            .Create()
            .WithIdentity("daily.cron", "bili")
            .ForJob("DailyJob", "bili")
            .WithCronSchedule("0 0 9 * * ?")
            .Build();
        var deferred = ScheduledTaskRandomDelay.CreateDeferredTrigger(
            source,
            scheduled,
            scheduled,
            seconds
        );
        Assert.Equal(scheduled.AddSeconds(seconds), deferred.StartTimeUtc);
        Assert.Equal(source.JobKey, deferred.JobKey);
        Assert.True(ScheduledTaskRandomDelay.IsDeferred(deferred));
        Assert.Equal(0, Assert.IsAssignableFrom<ISimpleTrigger>(deferred).RepeatCount);
    }

    [Fact]
    public void CreateDeferredTrigger_LateCron_DoesNotAddAnotherTwoHours()
    {
        var scheduled = DateTimeOffset.Parse("2026-12-09T09:00:00+08:00");
        var now = scheduled.AddMinutes(150);
        var source = TriggerBuilder
            .Create()
            .WithIdentity("daily.cron", "bili")
            .ForJob("DailyJob", "bili")
            .WithCronSchedule("0 0 9 * * ?")
            .Build();
        var deferred = ScheduledTaskRandomDelay.CreateDeferredTrigger(source, scheduled, now, 7200);
        Assert.Equal(now, deferred.StartTimeUtc);
    }

    [Fact]
    public void IsDue_RandomWindow_ProtectsLatestStartAndRecoveryGrace()
    {
        var start = DateTimeOffset.Parse("2026-12-09T09:00:00+08:00");
        var grace = TaskDueTimeCalculator.DefaultGrace + TimeSpan.FromMinutes(120);
        Assert.False(TaskDueTimeCalculator.IsDue("0 0 9 * * ?", start.AddMinutes(120), grace));
        Assert.True(TaskDueTimeCalculator.IsDue("0 0 9 * * ?", start.AddMinutes(130), grace));
    }

    [Fact]
    public async Task EnterAsync_SameTask_CannotOverlapRecoveryAndScheduledRun()
    {
        var key = new JobKey(Guid.NewGuid().ToString());
        using var first = await TaskExecutionGate.EnterAsync(key, default);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            TaskExecutionGate.EnterAsync(key, cancelled.Token)
        );
        first.Dispose();
        using var next = await TaskExecutionGate.EnterAsync(key, default);
    }

    private static IConfiguration Config(int minutes) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>
                {
                    ["WebRandomDelay:MaxMinutes"] = minutes.ToString(),
                }
            )
            .Build();
}
