using System.Collections.Concurrent;
using Quartz;

namespace Ray.BiliBiliTool.Web.Services;

/// <summary>Serializes scheduled execution and per-account recovery of the same task.</summary>
public static class TaskExecutionGate
{
    private static readonly ConcurrentDictionary<JobKey, SemaphoreSlim> Gates = new();

    public static async Task<IDisposable> EnterAsync(JobKey key, CancellationToken token)
    {
        var gate = Gates.GetOrAdd(key, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(token);
        return new Lease(gate);
    }

    private sealed class Lease(SemaphoreSlim gate) : IDisposable
    {
        private SemaphoreSlim? _gate = gate;

        public void Dispose() => Interlocked.Exchange(ref _gate, null)?.Release();
    }
}
