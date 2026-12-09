using Quartz;

namespace Ray.BiliBiliTool.Web.Services;

/// <summary>Persists a one-shot trigger instead of sleeping inside a Quartz worker.</summary>
public sealed class ScheduledTaskRandomDelay(
    IConfiguration configuration,
    ILogger<ScheduledTaskRandomDelay> logger
) : ITriggerListener
{
    public const string DeferredKey = "BiliTool.RandomDelay.Deferred";
    public const string SourceTriggerKey = "BiliTool.RandomDelay.SourceTrigger";
    public const string SourceGroupKey = "BiliTool.RandomDelay.SourceGroup";

    public static int MaxMinutes(IConfiguration configuration, string jobName)
    {
        var max = configuration.GetValue("WebRandomDelay:MaxMinutes", 0);
        if (max is < 0 or > 120)
            throw new InvalidOperationException(
                "WebRandomDelay:MaxMinutes must be between 0 and 120."
            );

        var jobs = (configuration["WebRandomDelay:Jobs"] ?? "DailyJob,MangaJob").Split(
            ',',
            StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries
        );
        return
            TaskCatalog.All.Any(task => task.JobName == jobName)
            && jobs.Contains(jobName, StringComparer.Ordinal)
            ? max
            : 0;
    }

    public static bool IsDeferred(ITrigger trigger) =>
        trigger.JobDataMap.ContainsKey(DeferredKey) && trigger.JobDataMap.GetBoolean(DeferredKey);

    public static ITrigger CreateDeferredTrigger(
        ITrigger source,
        DateTimeOffset scheduledTime,
        DateTimeOffset now,
        int delaySeconds
    )
    {
        var due = scheduledTime.AddSeconds(delaySeconds);
        return TriggerBuilder
            .Create()
            .WithIdentity(
                $"{source.Key.Name}.RandomDelay.{scheduledTime.UtcTicks}",
                source.Key.Group
            )
            .ForJob(source.JobKey)
            .UsingJobData(DeferredKey, true)
            .UsingJobData(SourceTriggerKey, source.Key.Name)
            .UsingJobData(SourceGroupKey, source.Key.Group)
            .StartAt(due > now ? due : now)
            .WithSimpleSchedule(schedule =>
                schedule
                    .WithRepeatCount(0)
                    .WithMisfireInstruction(SimpleTriggerMisfireInstruction.FireNow)
            )
            .Build();
    }

    public async ValueTask<bool> VetoJobExecution(
        ITrigger trigger,
        IJobExecutionContext context,
        CancellationToken cancellationToken = default
    )
    {
        var scheduler = context.Scheduler;
        var jobKey = trigger.JobKey;

        if (IsDeferred(trigger))
        {
            var sourceKey = new TriggerKey(
                trigger.JobDataMap.GetString(SourceTriggerKey)!,
                trigger.JobDataMap.GetString(SourceGroupKey)!
            );
            var state = await scheduler.GetTriggerState(sourceKey, cancellationToken);
            var enabled =
                !SchedulerConfigurationStartup.ConfiguredJobs.TryGetValue(jobKey, out var section)
                || configuration.GetValue($"{section}:IsEnable", true);
            if (!enabled || state is TriggerState.Paused or TriggerState.None or TriggerState.Error)
            {
                logger.LogInformation(
                    "{job} delayed run cancelled: source schedule is disabled or paused",
                    jobKey
                );
                return true;
            }
            return false;
        }

        var maxMinutes = MaxMinutes(configuration, jobKey.Name);
        if (
            !TaskCatalog.All.Any(task => task.JobName == jobKey.Name)
            || (maxMinutes == 0 && trigger is ICronTrigger)
        )
            return false;

        var pending = (await scheduler.GetTriggersOfJob(jobKey, cancellationToken))
            .Where(IsDeferred)
            .ToArray();

        if (trigger is not ICronTrigger)
        {
            // Run-now replaces any pending delayed execution for this job.
            foreach (var delayed in pending)
                await scheduler.UnscheduleJob(delayed.Key, cancellationToken);
            return false;
        }

        if (pending.Length > 0)
        {
            logger.LogInformation(
                "{job} already has a delayed run; skipping overlapping cron fire",
                jobKey
            );
            return true;
        }

        var seconds = Random.Shared.Next(0, maxMinutes * 60 + 1);
        var now = scheduler.TimeProvider.GetUtcNow();
        var deferred = CreateDeferredTrigger(
            trigger,
            context.ScheduledFireTimeUtc ?? now,
            now,
            seconds
        );
        try
        {
            await scheduler.ScheduleJob(deferred, cancellationToken: cancellationToken);
        }
        catch (ObjectAlreadyExistsException)
        {
            // A repeated notification must not enqueue the same occurrence twice.
        }
        logger.LogInformation(
            "{job} random delay {seconds}s; execution planned for {time}",
            jobKey,
            seconds,
            deferred.StartTimeUtc.ToLocalTime()
        );
        return true;
    }
}
