using Scheduler.Core.Streaming;

namespace Scheduler.Core.Execution;

/// <summary>
/// Tempat output proses job "dituang". Implementasinya dua:
///   - LocalProcessSink  → tulis file log + broadcast ke RunRegistry (perilaku orchestrator, default)
///   - RemoteProcessSink → batch log & event via HTTP balik ke orchestrator (dipakai daemon)
/// Dibuat 1 instance per run, di-dispose abis proses keluar.
/// </summary>
public interface IProcessSink : IDisposable
{
    /// <summary>Tulis satu baris output proses (stdout atau stderr).</summary>
    void WriteLine(string line, bool isError);

    /// <summary>Broadcast event run (Started/Exited/StatusChanged) ke subscriber.</summary>
    void Publish(RunEvent evt);
}
