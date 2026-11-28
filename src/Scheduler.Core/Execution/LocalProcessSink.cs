using Scheduler.Core.Streaming;

namespace Scheduler.Core.Execution;

/// <summary>
/// Sink standar di sisi orchestrator: append baris log ke file dan
/// broadcast event ke subscriber live (SSE) via RunRegistry.
/// Perilakunya persis kode lama yang tadinya inline di ProcessRunner — cuma dipindah.
/// </summary>
public class LocalProcessSink : IProcessSink
{
    private readonly StreamWriter _logWriter;
    private readonly RunRegistry _registry;
    private readonly Guid _runId;

    public LocalProcessSink(RunRegistry registry, Guid runId, string logFilePath)
    {
        _registry = registry;
        _runId = runId;
        var fullPath = Path.GetFullPath(logFilePath);
        Directory.CreateDirectory(Path.GetDirectoryName(fullPath)!);
        // Reset file log di awal run
        System.IO.File.WriteAllTextAsync(fullPath, string.Empty).GetAwaiter().GetResult();
        _logWriter = new StreamWriter(fullPath, append: true, System.Text.Encoding.UTF8) { AutoFlush = true };
    }

    public void WriteLine(string line, bool isError)
    {
        _logWriter.WriteLine(line);
        _registry.Publish(_runId, new RunEvent(_runId, RunEventType.Log, line, isError));
    }

    public void Publish(RunEvent evt) => _registry.Publish(_runId, evt);

    public void Dispose() => _logWriter.Dispose();
}
