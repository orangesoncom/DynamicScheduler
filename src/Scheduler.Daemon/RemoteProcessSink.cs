using System.Collections.Concurrent;
using Scheduler.Core.Execution;
using Scheduler.Core.Streaming;

namespace Scheduler.Daemon;

/// <summary>
/// Sink buat ProcessRunner di sisi daemon: kumpulin baris log di buffer dan kirim
/// ke orchestrator secara batch (biar gak spam HTTP per baris). Event Started/Exited
/// dikirim langsung (gak di-buffer) karena timing-nya penting.
/// </summary>
public class RemoteProcessSink : IProcessSink
{
    private readonly OrchestratorClient _client;
    private readonly Guid _runId;
    private readonly TimeSpan _flushInterval;
    private readonly ConcurrentQueue<(string Text, bool IsError)> _buffer = new();
    private readonly Task _flusher;
    private readonly CancellationTokenSource _cts = new();
    private int _pending;

    public RemoteProcessSink(OrchestratorClient client, Guid runId, TimeSpan? flushInterval = null)
    {
        _client = client;
        _runId = runId;
        _flushInterval = flushInterval ?? TimeSpan.FromMilliseconds(500);
        _flusher = Task.Run(FlushLoopAsync);
    }

    public void WriteLine(string line, bool isError)
    {
        _buffer.Enqueue((line, isError));
        Interlocked.Increment(ref _pending);
    }

    public void Publish(RunEvent evt)
    {
        // Event non-log dikirim langsung; event Log biasanya dateng dari WriteLine (skip biar gak dobel)
        if (evt.Type == RunEventType.Started)
            _client.PostRunStartedAsync(_runId).GetAwaiter().GetResult();
    }

    private async Task FlushLoopAsync()
    {
        while (!_cts.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_flushInterval, _cts.Token);
                await FlushAsync();
            }
            catch (OperationCanceledException) { break; }
            catch { /* retry di iterasi berikutnya — log gak boleh bikin run gagal */ }
        }
        // Flush sisa terakhir pas dispose
        try { await FlushAsync(); } catch { }
    }

    private async Task FlushAsync()
    {
        if (Interlocked.Exchange(ref _pending, 0) == 0) return;
        var lines = new List<(string Text, bool IsError)>();
        while (_buffer.TryDequeue(out var item)) lines.Add(item);
        if (lines.Count > 0)
            await _client.PostLogsAsync(_runId, lines);
    }

    public void Dispose()
    {
        // Stop flusher, pastiin sisa buffer kekirim sebelum proses dianggep selesai
        _cts.Cancel();
        try { _flusher.Wait(TimeSpan.FromSeconds(5)); } catch { }
        _cts.Dispose();
    }
}
