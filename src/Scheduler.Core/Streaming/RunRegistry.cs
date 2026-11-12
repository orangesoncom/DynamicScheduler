using System.Collections.Concurrent;
using System.Threading.Channels;

namespace Scheduler.Core.Streaming;

/// <summary>
/// Nyimpen run yang lagi aktif (overlap guard, per-job) dan nyediain broadcast channel
/// buat streaming output proses ke subscriber SSE.
/// Key-nya JobId, jadi job beda gak akan blokir satu sama lain.
/// </summary>
public class RunRegistry
{
    private readonly ConcurrentDictionary<Guid, ActiveRunInfo> _activeRuns = new(); // jobId -> run aktif
    private readonly ConcurrentDictionary<Guid, Channel<RunEvent>> _streams = new(); // runId -> channel broadcast

    /// <summary>
    /// Klaim slot "run aktif" untuk sebuah job secara atomik.
    /// Return run yang udah aktif kalau masih jalan (overlap), atau null kalau klaim sukses.
    /// </summary>
    public ActiveRunInfo? TryBeginRun(Guid jobId, Guid runId, string triggerType)
    {
        var info = new ActiveRunInfo(runId, triggerType, DateTime.UtcNow);
        return _activeRuns.TryAdd(jobId, info) ? null : _activeRuns[jobId];
    }

    public void EndRun(Guid jobId, Guid runId)
    {
        // Hapus cuma kalau run ini masih yang terdaftar (jaga race dengan klaim yang lebih baru, walau overlap gak diizinkan)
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

    /// <summary>Bikin broadcast channel untuk output sebuah run.</summary>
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

    /// <summary>Subscribe ke output live sebuah run. Return null kalau run-nya gak ada live stream (udah selesai).</summary>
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
