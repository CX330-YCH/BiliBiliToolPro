using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Quartz;
using Ray.BiliBiliTool.Host.IntegrationTests.Support;
using Ray.BiliBiliTool.Web.Services;

namespace Ray.BiliBiliTool.Host.IntegrationTests;

[Collection("Host boot")]
public class RandomDelaySchedulingTests
{
    [Fact]
    public async Task CronFire_DelaysOnce_AndRunNowRemovesPendingExecution()
    {
        using var factory = new WebHostFactory();
        var scheduler = await Scheduler(factory);
        await scheduler.Standby();
        var jobKey = new JobKey("DailyJob", "RandomDelayTests");
        var source = Source(jobKey);
        var listener = Listener();
        try
        {
            await scheduler.ScheduleJob(
                JobBuilder.Create<NoOpJob>().WithIdentity(jobKey).Build(),
                source
            );
            var before = scheduler.TimeProvider.GetUtcNow();
            var context = Context(scheduler, source, before);
            Assert.True(await ((ITriggerListener)listener).VetoJobExecution(source, context));
            Assert.True(await ((ITriggerListener)listener).VetoJobExecution(source, context));
            var pending = Assert.Single(
                await scheduler.GetTriggersOfJob(jobKey),
                ScheduledTaskRandomDelay.IsDeferred
            );
            Assert.InRange(pending.StartTimeUtc, before, before.AddMinutes(120));

            var manual = TriggerBuilder.Create().ForJob(jobKey).StartNow().Build();
            Assert.False(
                await ((ITriggerListener)listener).VetoJobExecution(
                    manual,
                    Context(scheduler, manual, before)
                )
            );
            Assert.DoesNotContain(
                await scheduler.GetTriggersOfJob(jobKey),
                ScheduledTaskRandomDelay.IsDeferred
            );
        }
        finally
        {
            await scheduler.DeleteJob(jobKey);
            await scheduler.Start();
        }
    }

    [Fact]
    public async Task DeferredTrigger_HostRestart_PreservesExactFireTime()
    {
        var jobKey = new JobKey("MangaJob", "RandomDelayRestartTests");
        TriggerKey deferredKey;
        DateTimeOffset due;
        using (var first = new WebHostFactory())
        {
            var scheduler = await Scheduler(first);
            await scheduler.Standby();
            var source = Source(jobKey);
            await scheduler.ScheduleJob(
                JobBuilder.Create<NoOpJob>().WithIdentity(jobKey).Build(),
                source
            );
            var now = scheduler.TimeProvider.GetUtcNow();
            var deferred = ScheduledTaskRandomDelay.CreateDeferredTrigger(source, now, now, 7200);
            await scheduler.ScheduleJob(deferred);
            deferredKey = deferred.Key;
            due = deferred.StartTimeUtc;
        }

        using var second = new WebHostFactory();
        var restarted = await Scheduler(second);
        try
        {
            var reloaded = await restarted.GetTrigger(deferredKey);
            Assert.NotNull(reloaded);
            Assert.Equal(due, reloaded.StartTimeUtc);
            Assert.True(ScheduledTaskRandomDelay.IsDeferred(reloaded));
            Assert.Equal(0, Assert.IsAssignableFrom<ISimpleTrigger>(reloaded).RepeatCount);
        }
        finally
        {
            await restarted.DeleteJob(jobKey);
        }
    }

    [Fact]
    public async Task DeferredTrigger_PausedSource_DoesNotExecute()
    {
        using var factory = new WebHostFactory();
        var scheduler = await Scheduler(factory);
        var jobKey = new JobKey("DailyJob", "RandomDelayPausedTests");
        var source = Source(jobKey);
        try
        {
            await scheduler.ScheduleJob(
                JobBuilder.Create<NoOpJob>().WithIdentity(jobKey).Build(),
                source
            );
            var now = scheduler.TimeProvider.GetUtcNow();
            var deferred = ScheduledTaskRandomDelay.CreateDeferredTrigger(source, now, now, 7200);
            Assert.False(
                await ((ITriggerListener)Listener()).VetoJobExecution(
                    deferred,
                    Context(scheduler, deferred, now)
                )
            );
            await scheduler.PauseTrigger(source.Key);
            Assert.True(
                await ((ITriggerListener)Listener()).VetoJobExecution(
                    deferred,
                    Context(scheduler, deferred, now)
                )
            );
        }
        finally
        {
            await scheduler.DeleteJob(jobKey);
        }
    }

    public sealed class NoOpJob : IJob
    {
        public ValueTask Execute(IJobExecutionContext context, CancellationToken token) =>
            ValueTask.CompletedTask;
    }

    private static ITrigger Source(JobKey key) =>
        TriggerBuilder
            .Create()
            .WithIdentity($"{key.Name}.Cron.Trigger", key.Group)
            .ForJob(key)
            .WithCronSchedule("0 0 0 1 1 ?")
            .Build();

    private static ScheduledTaskRandomDelay Listener() =>
        new(
            new ConfigurationBuilder()
                .AddInMemoryCollection(
                    new Dictionary<string, string?> { ["WebRandomDelay:MaxMinutes"] = "120" }
                )
                .Build(),
            NullLogger<ScheduledTaskRandomDelay>.Instance
        );

    private static async Task<IScheduler> Scheduler(WebHostFactory factory) =>
        await factory.Services.GetRequiredService<ISchedulerFactory>().GetScheduler();

    private static IJobExecutionContext Context(
        IScheduler scheduler,
        ITrigger trigger,
        DateTimeOffset scheduled
    )
    {
        var context = DispatchProxy.Create<IJobExecutionContext, ContextProxy>();
        var proxy = (ContextProxy)(object)context;
        proxy.Scheduler = scheduler;
        proxy.Trigger = trigger;
        proxy.Scheduled = scheduled;
        return context;
    }

    public class ContextProxy : DispatchProxy
    {
        public IScheduler Scheduler { get; set; } = null!;
        public ITrigger Trigger { get; set; } = null!;
        public DateTimeOffset Scheduled { get; set; }

        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            method!.Name switch
            {
                "get_Scheduler" => Scheduler,
                "get_Trigger" => Trigger,
                "get_ScheduledFireTimeUtc" => (DateTimeOffset?)Scheduled,
                _ => throw new NotSupportedException(method.Name),
            };
    }
}
