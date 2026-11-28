using Microsoft.Extensions.Logging;
using Scheduler.Core;
using Scheduler.Core.Daemons;
using Scheduler.Core.Execution;
using Scheduler.Data.Entities;

namespace Scheduler.Daemon;

/// <summary>
/// Eksekutor komando di sisi daemon: pull artifact → extract → jalanin proses via
/// ProcessRunner (reuse penuh) dengan RemoteProcessSink → lapor hasil balik ke orchestrator.
/// Daemon gak punya DB — semua state tetap di orchestrator.
/// </summary>
public class CommandExecutor
{
    private readonly OrchestratorClient _client;
    private readonly string _workDir;
    private readonly ILogger<CommandExecutor> _logger;
    private readonly ILoggerFactory _loggerFactory;

    public CommandExecutor(OrchestratorClient client, string workDir, ILoggerFactory loggerFactory)
    {
        _client = client;
        _workDir = workDir;
        _loggerFactory = loggerFactory;
        _logger = loggerFactory.CreateLogger<CommandExecutor>();
    }

    public async Task ExecuteAsync(DaemonCommandDto cmd, CancellationToken ct)
    {
        switch (cmd.Type)
        {
            case "run":
                await ExecuteRunAsync(cmd, ct);
                break;
            case "cancel":
                // MVP: cancel di-track in-memory per run yang lagi jalan di daemon ini
                if (_cancellations.TryRemove(cmd.TargetRunId ?? cmd.RunId, out var cts))
                {
                    _logger.LogInformation("Cancel run {Run} diminta orchestrator", cmd.TargetRunId);
                    cts.Cancel();
                }
                break;
        }
    }

    // runId → CTS buat cancel run yang lagi jalan di daemon ini
    private readonly System.Collections.Concurrent.ConcurrentDictionary<Guid, CancellationTokenSource> _cancellations = new();

    private async Task ExecuteRunAsync(DaemonCommandDto cmd, CancellationToken ct)
    {
        var runId = cmd.RunId;
        var runFolder = Path.Combine(_workDir, "runs", runId.ToString("N"));
        var artifactFolder = Path.Combine(runFolder, "artifact");
        Directory.CreateDirectory(artifactFolder);

        var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _cancellations[runId] = cts;

        try
        {
            // 1. Pull artifact dari orchestrator
            _logger.LogInformation("Run {Run}: download artifact job {Job}", runId, cmd.JobId);
            var zipPath = Path.Combine(runFolder, "artifact.zip");
            await _client.DownloadArtifactAsync(cmd.JobId, zipPath, ct);

            // 2. Extract dengan zip-slip guard sederhana
            System.IO.Compression.ZipFile.ExtractToDirectory(zipPath, artifactFolder, overwriteFiles: true);
            File.Delete(zipPath);

            var entryPath = Path.Combine(artifactFolder, cmd.EntryFileName ?? "");
            if (!File.Exists(entryPath))
            {
                await ReportAsync(runId, "failed", null, $"Entry file '{cmd.EntryFileName}' gak ada di artifact.");
                return;
            }

            // 3. Eksekusi via ProcessRunner (reuse penuh) dengan sink remote
            var entryType = (EntryType)cmd.EntryType;
            var job = new Job
            {
                Id = cmd.JobId,
                Name = $"remote-{cmd.JobId}", // cuma buat log
                ArtifactPath = artifactFolder,  // full path (beda konvensi dengan orchestrator: ini absolute)
                EntryFileName = cmd.EntryFileName ?? "",
                EntryType = entryType,
                EntryOS = cmd.EntryOS,
                Arguments = cmd.Arguments ?? "",
                EnvironmentVariables = cmd.EnvironmentVariables ?? "{}",
                TimeZoneId = cmd.TimeZoneId ?? "Asia/Jakarta",
                TimeoutMinutes = cmd.TimeoutMinutes
            };
            var run = new JobRun { Id = runId, JobId = cmd.JobId, LogFilePath = "" };

            var options = new SchedulerOptions { BasePath = runFolder };
            var runner = new ProcessRunner(
                _loggerFactory.CreateLogger<ProcessRunner>(),
                options);

            // ProcessRunner bikin WorkingDirectory dari BasePath+ArtifactPath → karena ArtifactPath
            // kita absolute, hasil combine-nya tetap nunjuk folder artifact yang bener.
            using var sink = new RemoteProcessSink(_client, runId);
            var result = await runner.ExecuteAsync(job, run, sink, cts.Token);

            var status = result.Status switch
            {
                RunStatus.Success => "success",
                RunStatus.Cancelled => "cancelled",
                RunStatus.Timeout => "timeout",
                _ => "failed"
            };
            _logger.LogInformation("Run {Run} selesai: {Status} exit={Exit}", runId, status, result.ExitCode);
            await ReportAsync(runId, status, result.ExitCode, result.ErrorMessage);
        }
        catch (OperationCanceledException)
        {
            await ReportAsync(runId, "cancelled", null, "Cancelled via orchestrator.");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Run {Run} gagal dengan exception", runId);
            await ReportAsync(runId, "failed", null, $"Daemon error: {ex.Message}");
        }
        finally
        {
            _cancellations.TryRemove(runId, out _);
            cts.Dispose();
        }
    }

    private Task ReportAsync(Guid runId, string status, int? exitCode, string? error) =>
        _client.PostRunCompleteAsync(runId, status, exitCode, error);
}
