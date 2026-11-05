using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Scheduler.Core.Streaming;
using Scheduler.Data.Entities;

namespace Scheduler.Core.Execution;

/// <summary>Result of executing a job process.</summary>
public record ProcessRunResult(int? ExitCode, RunStatus Status, string? ErrorMessage);

/// <summary>
/// Executes a job as a separate OS process, streaming stdout/stderr lines
/// to the log file and to live subscribers via the RunRegistry.
/// Fully async — multiple jobs can run in parallel; serial-per-job is enforced upstream.
/// </summary>
public class ProcessRunner
{
    private readonly RunRegistry _registry;
    private readonly ILogger<ProcessRunner> _logger;
    private readonly SchedulerOptions _options;

    public ProcessRunner(RunRegistry registry, ILogger<ProcessRunner> logger, SchedulerOptions options)
    {
        _registry = registry;
        _logger = logger;
        _options = options;
    }

    public async Task<ProcessRunResult> ExecuteAsync(Job job, JobRun run, CancellationToken ct)
    {
        var (fileName, argv) = ResolveCommand(job);
        if (fileName is null)
        {
            return new ProcessRunResult(null, RunStatus.Failed, $"Cannot resolve executable for entry '{job.EntryFileName}' (EntryType={job.EntryType}).");
        }

        var psi = new ProcessStartInfo
        {
            FileName = fileName,
            // ArgumentList passes each argument as a separate native argv entry —
            // no shell-style re-parsing, so values with spaces/semicolons/quotes arrive intact.
            WorkingDirectory = _options.BasePath is { Length: > 0 }
                ? Path.Combine(_options.BasePath, "data", "artifacts", job.ArtifactPath)
                : Path.Combine("data", "artifacts", job.ArtifactPath),
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
            StandardOutputEncoding = System.Text.Encoding.UTF8,
            StandardErrorEncoding = System.Text.Encoding.UTF8
        };
        foreach (var a in argv) psi.ArgumentList.Add(a);

        foreach (var (k, v) in job.GetEnv())
            psi.Environment[k] = v;

        // Jobs see the job's timezone as their local time (TZ) and can read it back via TZ_NAME
        psi.Environment["TZ"] = job.TimeZoneId;
        psi.Environment["SCHEDULER_TIMEZONE"] = job.TimeZoneId;
        psi.Environment["SCHEDULER_JOB_ID"] = job.Id.ToString();
        psi.Environment["SCHEDULER_RUN_ID"] = run.Id.ToString();

        _logger.LogInformation("Starting job {Job} run {Run}: {File} {Args}", job.Name, run.Id, fileName, string.Join(' ', argv.Select(QuoteForLog)));

        var process = new Process { StartInfo = psi };
        try
        {
            process.Start();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to start process for job {Job}", job.Name);
            return new ProcessRunResult(null, RunStatus.Failed, $"Failed to start process: {ex.Message}");
        }

        _registry.Publish(run.Id, new RunEvent(run.Id, RunEventType.Started,
            Status: RunStatus.Running.ToString()));

        // Read stdout/stderr concurrently — each line is appended to the log file
        // and broadcast to live subscribers. Single shared writer + lock => lines never interleave.
        var logFile = Path.GetFullPath(Path.Combine(_options.BasePath, run.LogFilePath));
        Directory.CreateDirectory(Path.GetDirectoryName(logFile)!);
        await System.IO.File.WriteAllTextAsync(logFile, string.Empty, ct);

        using var logWriter = new StreamWriter(logFile, append: true, System.Text.Encoding.UTF8) { AutoFlush = true };
        var logLock = new object();

        var pumpOut = PumpAsync(process.StandardOutput, run.Id, isError: false, logWriter, logLock, ct);
        var pumpErr = PumpAsync(process.StandardError, run.Id, isError: true, logWriter, logLock, ct);

        // Timeout handling
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (job.TimeoutMinutes is > 0)
            timeoutCts.CancelAfter(TimeSpan.FromMinutes(job.TimeoutMinutes.Value));

        try
        {
            await process.WaitForExitAsync(timeoutCts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // Timeout fired
            _logger.LogWarning("Job {Job} run {Run} timed out, killing process tree", job.Name, run.Id);
            KillTree(process);
            await Task.WhenAll(pumpOut, pumpErr).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return new ProcessRunResult(null, RunStatus.Timeout, $"Process exceeded timeout of {job.TimeoutMinutes} minutes.");
        }
        catch (OperationCanceledException)
        {
            // External cancellation (manual cancel endpoint)
            _logger.LogInformation("Job {Job} run {Run} was cancelled, killing process tree", job.Name, run.Id);
            KillTree(process);
            await Task.WhenAll(pumpOut, pumpErr).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return new ProcessRunResult(process.HasExited ? process.ExitCode : null, RunStatus.Cancelled, "Run was cancelled.");
        }

        await Task.WhenAll(pumpOut, pumpErr).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        var exitCode = process.ExitCode;
        var status = exitCode == 0 ? RunStatus.Success : RunStatus.Failed;
        _logger.LogInformation("Job {Job} run {Run} exited with code {Code} ({Status})", job.Name, run.Id, exitCode, status);
        return new ProcessRunResult(exitCode, status, exitCode == 0 ? null : $"Process exited with code {exitCode}.");
    }

    private async Task PumpAsync(StreamReader reader, Guid runId, bool isError,
        StreamWriter logWriter, object logLock, CancellationToken ct)
    {
        try
        {
            while (await reader.ReadLineAsync(ct) is { } line)
            {
                lock (logLock)
                {
                    logWriter.WriteLine(line);
                }
                _registry.Publish(runId, new RunEvent(runId, RunEventType.Log, line, isError));
            }
        }
        catch (OperationCanceledException) { /* process killed */ }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error pumping output for run {Run}", runId);
        }
    }

    /// <summary>Resolve executable + argument list for the job's entry point.
    /// Returns null FileName when the artifact/entry file does not exist.</summary>
    private (string? FileName, List<string> Argv) ResolveCommand(Job job)
    {
        var entryFullPath = Path.GetFullPath(Path.Combine(_options.BasePath, "data", "artifacts", job.ArtifactPath, job.EntryFileName));
        if (!File.Exists(entryFullPath))
            return (null, new List<string>());

        var argv = job.GetArgv(); // already parsed: quotes handled, spaces inside values preserved

        return job.EntryType switch
        {
            // argv[0] is the dll/jar path; user args follow as separate entries (no re-quoting!)
            EntryType.DotnetDll => (ResolveDotNet(), new List<string> { entryFullPath }.Concat(argv).ToList()),
            EntryType.JavaJar => (ResolveJava(), new List<string> { "-jar", entryFullPath }.Concat(argv).ToList()),
            EntryType.NativeExecutable => (entryFullPath, argv.ToList()),
            _ => (null, new List<string>())
        };
    }

    private static string? _dotnetPath;
    private static string ResolveDotNet()
    {
        if (_dotnetPath is not null) return _dotnetPath;
        // Prefer DOTNET_ROOT, fall back to PATH lookup
        var root = Environment.GetEnvironmentVariable("DOTNET_ROOT");
        if (!string.IsNullOrEmpty(root))
        {
            var candidate = Path.Combine(root, OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet");
            if (File.Exists(candidate)) return _dotnetPath = candidate;
        }
        return _dotnetPath = OperatingSystem.IsWindows() ? "dotnet" : "dotnet";
    }

    private static string? _javaPath;
    private static string ResolveJava()
    {
        if (_javaPath is not null) return _javaPath;
        // Prefer JAVA_HOME, fall back to PATH lookup
        var home = Environment.GetEnvironmentVariable("JAVA_HOME");
        if (!string.IsNullOrEmpty(home))
        {
            var candidate = Path.Combine(home, "bin", OperatingSystem.IsWindows() ? "java.exe" : "java");
            if (File.Exists(candidate)) return _javaPath = candidate;
        }
        return _javaPath = "java"; // rely on PATH; a missing java surfaces as a clear run error
    }

    /// <summary>Whether a java executable can be located on this host (JAVA_HOME or PATH).</summary>
    public static bool IsJavaAvailable()
    {
        if (_javaPath is not null && _javaPath != "java") return true;
        var home = Environment.GetEnvironmentVariable("JAVA_HOME");
        if (!string.IsNullOrEmpty(home) && File.Exists(Path.Combine(home, "bin", OperatingSystem.IsWindows() ? "java.exe" : "java")))
            return true;
        try
        {
            using var probe = Process.Start(new ProcessStartInfo("java", "-version")
            {
                UseShellExecute = false,
                CreateNoWindow = true,
                RedirectStandardError = true, // java -version prints to stderr
                RedirectStandardOutput = true
            });
            probe?.WaitForExit(5000);
            return probe?.ExitCode == 0;
        }
        catch { return false; }
    }

    /// <summary>Log display only — quotes args containing spaces so the command line is readable.</summary>
    private static string QuoteForLog(string arg) =>
        arg.Contains(' ') ? $"\"{arg}\"" : arg;

    private static void KillTree(Process process)
    {
        try
        {
            if (process.HasExited) return;
            if (OperatingSystem.IsWindows())
            {
                // taskkill /T kills the whole tree
                using var killer = Process.Start(new ProcessStartInfo
                {
                    FileName = "taskkill",
                    Arguments = $"/PID {process.Id} /T /F",
                    CreateNoWindow = true,
                    UseShellExecute = false
                });
                killer?.WaitForExit(5000);
            }
            else
            {
                process.Kill(entireProcessTree: true);
            }
        }
        catch (Exception)
        {
            try { if (!process.HasExited) process.Kill(); } catch { /* best effort */ }
        }
    }
}
