using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Scheduler.Core.Streaming;
using Scheduler.Data.Entities;

namespace Scheduler.Core.Execution;

/// <summary>Hasil eksekusi proses job.</summary>
public record ProcessRunResult(int? ExitCode, RunStatus Status, string? ErrorMessage);

/// <summary>
/// Jalanin job sebagai proses OS terpisah, stream stdout/stderr-nya
/// ke file log dan ke subscriber live via RunRegistry.
/// Full async — banyak job bisa jalan paralel; serial-per-job dijaga di lapisan atas.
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
            // ArgumentList nge-pass tiap argumen sebagai entri argv native terpisah —
            // gak ada re-parsing gaya shell, jadi value yang ada spasi/titik-koma/kutip nyampe utuh.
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

        // Job liat timezone job sebagai local time-nya (TZ), bisa dibaca balik via TZ_NAME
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

        // Baca stdout/stderr secara paralel — tiap baris di-append ke file log
        // dan di-broadcast ke subscriber live. Satu writer bersama + lock => baris gak bakal nyempil.
        var logFile = Path.GetFullPath(Path.Combine(_options.BasePath, run.LogFilePath));
        Directory.CreateDirectory(Path.GetDirectoryName(logFile)!);
        await System.IO.File.WriteAllTextAsync(logFile, string.Empty, ct);

        using var logWriter = new StreamWriter(logFile, append: true, System.Text.Encoding.UTF8) { AutoFlush = true };
        var logLock = new object();

        var pumpOut = PumpAsync(process.StandardOutput, run.Id, isError: false, logWriter, logLock, ct);
        var pumpErr = PumpAsync(process.StandardError, run.Id, isError: true, logWriter, logLock, ct);

        // Timeout
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (job.TimeoutMinutes is > 0)
            timeoutCts.CancelAfter(TimeSpan.FromMinutes(job.TimeoutMinutes.Value));

        try
        {
            await process.WaitForExitAsync(timeoutCts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // Timeout ke-trigger
            _logger.LogWarning("Job {Job} run {Run} timed out, killing process tree", job.Name, run.Id);
            KillTree(process);
            await Task.WhenAll(pumpOut, pumpErr).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return new ProcessRunResult(null, RunStatus.Timeout, $"Process exceeded timeout of {job.TimeoutMinutes} minutes.");
        }
        catch (OperationCanceledException)
        {
            // Cancel dari luar (endpoint cancel manual)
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
        catch (OperationCanceledException) { /* proses di-kill */ }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error pumping output for run {Run}", runId);
        }
    }

    /// <summary>Resolve executable + daftar argumen buat entry point job.
    /// Return FileName null kalau artifact/entry file-nya gak ada.</summary>
    private (string? FileName, List<string> Argv) ResolveCommand(Job job)
    {
        var entryFullPath = Path.GetFullPath(Path.Combine(_options.BasePath, "data", "artifacts", job.ArtifactPath, job.EntryFileName));
        if (!File.Exists(entryFullPath))
            return (null, new List<string>());

        var argv = job.GetArgv(); // udah ke-parse: kutip di-handle, spasi di dalam value dijaga

        return job.EntryType switch
        {
            // argv[0] adalah path dll/jar; args user nyusul sebagai entri terpisah (gak di-re-quote!)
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
        // Prioritas DOTNET_ROOT, fallback ke lookup PATH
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
        // Prioritas JAVA_HOME, fallback ke lookup PATH
        var home = Environment.GetEnvironmentVariable("JAVA_HOME");
        if (!string.IsNullOrEmpty(home))
        {
            var candidate = Path.Combine(home, "bin", OperatingSystem.IsWindows() ? "java.exe" : "java");
            if (File.Exists(candidate)) return _javaPath = candidate;
        }
        return _javaPath = "java"; // andelin PATH; java yang gak ada bakal muncul sebagai error run yang jelas
    }

    /// <summary>Apakah executable java bisa ditemuin di host ini (JAVA_HOME atau PATH).</summary>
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
                RedirectStandardError = true, // java -version nge-print ke stderr
                RedirectStandardOutput = true
            });
            probe?.WaitForExit(5000);
            return probe?.ExitCode == 0;
        }
        catch { return false; }
    }

    /// <summary>Cuma buat tampilan log — kasih kutip ke arg yang ada spasinya biar command line-nya kebaca.</summary>
    private static string QuoteForLog(string arg) =>
        arg.Contains(' ') ? $"\"{arg}\"" : arg;

    private static void KillTree(Process process)
    {
        try
        {
            if (process.HasExited) return;
            if (OperatingSystem.IsWindows())
            {
                // taskkill /T bunuh satu tree sekaligus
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
            try { if (!process.HasExited) process.Kill(); } catch { /* usaha terbaik aja */ }
        }
    }
}
