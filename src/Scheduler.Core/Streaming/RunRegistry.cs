using System.Collections.Concurrent;
using System.Threading.Channels;

namespace Scheduler.Core.Streaming;

/// <summary>
/// Tracks active runs (overlap guard, per-job) and provides broadcast channels
/// for streaming process output to SSE subscribers.
/// Keyed per JobId, so different jobs never block each other.
/// </summary>
public class RunRegistry
{
    private readonly ConcurrentDictionary<Guid, ActiveRunInfo> _activeRuns = new(); // jobId -> active run
    private readonly ConcurrentDictionary<Guid, Channel<RunEvent>> _streams = new(); // runId -> broadcast channel

    /// <summary>
    /// Atomically claims the "active run" slot for a job.
    /// Returns the existing active run if one is still running (overlap), otherwise null after claiming.
    /// </summary>
    public ActiveRunInfo? TryBeginRun(Guid jobId, Guid runId, string triggerType)
    {
        var info = new ActiveRunInfo(runId, triggerType, DateTime.UtcNow);
        return _activeRuns.TryAdd(jobId, info) ? null : _activeRuns[jobId];
    }

    public void EndRun(Guid jobId, Guid runId)
    {
        // Only remove if this run is still the registered one (guards race with newer claim, though overlap is disallowed)
        if (_activeRuns.TryGetValue(jobId, out var current) && current.RunId == runId)
        {
            _activeRuns.TryRemove(new KeyValuePair<Guid, ActiveRunInfo>(jobId, current));
        }
        if (_streams.TryRemove(runId, out var channel))
        {
            channel.Writer.TryComplete();
        }
    }

    public ActiveRunInfo? GetActiveRun(Guid jobId) =>
        _activeRuns.TryGetValue(jobId, out var info) ? info : null;

    public bool IsRunning(Guid jobId) => _activeRuns.ContainsKey(jobId);

    /// <summary>Create a broadcast channel for a run's output.</summary>
    public Channel<RunEvent> CreateStream(Guid runId)
    {
        var channel = Channel.CreateUnbounded<RunEvent>(new UnboundedChannelOptions
        {
            SingleReader = false,
            SingleWriter = true
        });
        _streams[runId] = channel;
        return channel;
    }

    /// <summary>Subscribe to a run's live output. Returns null if the run has no live stream (already finished).</summary>
    public ChannelReader<RunEvent>? Subscribe(Guid runId) =>
        _streams.TryGetValue(runId, out var channel) ? channel.Reader : null;

    public void Publish(Guid runId, RunEvent evt)
    {
        if (_streams.TryGetValue(runId, out var channel))
        {
            channel.Writer.TryWrite(evt);
        }
    }
}
