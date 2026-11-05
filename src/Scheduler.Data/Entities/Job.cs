using System.Text.Json;

namespace Scheduler.Data.Entities;

public enum EntryType
{
    DotnetDll = 0,
    NativeExecutable = 1,
    JavaJar = 2
}

public enum TriggerType
{
    Cron = 0,
    Manual = 1
}

public enum RunStatus
{
    Pending = 0,
    Running = 1,
    Success = 2,
    Failed = 3,
    Cancelled = 4,
    Timeout = 5
}

public class Job
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public string Name { get; set; } = string.Empty;
    public string CronExpression { get; set; } = string.Empty;
    public string TimeZoneId { get; set; } = "Asia/Jakarta";

    // Artifact
    public string ArtifactPath { get; set; } = string.Empty;   // relative to artifacts root, e.g. "{jobId}"
    public string EntryFileName { get; set; } = string.Empty;  // e.g. "SampleJob.dll" or "SampleJob"
    public EntryType EntryType { get; set; } = EntryType.DotnetDll;
    public string? EntryOS { get; set; }                       // win | linux | osx (NativeExecutable only)

    // Execution
    public string Arguments { get; set; } = string.Empty;      // raw command-line style args string
    public string EnvironmentVariables { get; set; } = "{}";   // JSON object
    public bool AllowConcurrent { get; set; } = false;
    public bool Enabled { get; set; } = true;
    public int? TimeoutMinutes { get; set; }

    public DateTime? NextRunAt { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime UpdatedAt { get; set; } = DateTime.UtcNow;

    [System.Text.Json.Serialization.JsonIgnore]
    public List<JobRun> Runs { get; set; } = new();

    /// <summary>Parsed environment variables.</summary>
    public Dictionary<string, string> GetEnv()
    {
        if (string.IsNullOrWhiteSpace(EnvironmentVariables)) return new();
        try
        {
            return JsonSerializer.Deserialize<Dictionary<string, string>>(EnvironmentVariables) ?? new();
        }
        catch
        {
            return new();
        }
    }

    public TimeZoneInfo GetTimeZone()
    {
        try { return TimeZoneInfo.FindSystemTimeZoneById(TimeZoneId); }
        catch (TimeZoneNotFoundException)
        {
            try { return TimeZoneInfo.FindSystemTimeZoneById(TimeZoneId.Replace(" ", "_")); }
            catch { return TimeZoneInfo.Utc; }
        }
    }

    /// <summary>Formats a UTC timestamp in this job's timezone, e.g. "2026-11-04 16:30:05 +07".</summary>
    public string FormatTime(DateTime utc) =>
        TimeZoneInfo.ConvertTime(DateTime.SpecifyKind(utc, DateTimeKind.Utc), GetTimeZone())
            .ToString("yyyy-MM-dd HH:mm:ss");


    /// <summary>
    /// Split Arguments string into an argv-like array.
    /// Supports double-quoted values (spaces preserved), single-quoted values, and
    /// escaped quotes (\" or \') kept as literal characters. This is NOT shell parsing:
    /// no variable expansion, no pipes, no command chaining.
    /// </summary>
    public string[] GetArgv()
    {
        if (string.IsNullOrWhiteSpace(Arguments)) return Array.Empty<string>();
        var argv = new List<string>();
        var sb = new System.Text.StringBuilder();
        char? quote = null;
        for (var i = 0; i < Arguments.Length; i++)
        {
            var c = Arguments[i];

            // Backslash before a quote char = escaped, keep the quote literally
            if (c == '\\' && i + 1 < Arguments.Length && (Arguments[i + 1] == '"' || Arguments[i + 1] == '\''))
            {
                sb.Append(Arguments[++i]);
                continue;
            }

            // Open / close a quoted section (spaces inside are preserved)
            if (quote is null && (c == '"' || c == '\'')) { quote = c; continue; }
            if (quote == c) { quote = null; continue; }

            // Unquoted whitespace = argument separator
            if (quote is null && char.IsWhiteSpace(c))
            {
                if (sb.Length > 0) { argv.Add(sb.ToString()); sb.Clear(); }
                continue;
            }

            sb.Append(c);
        }
        // Unclosed quote: keep the trailing content rather than dropping it
        if (sb.Length > 0) argv.Add(sb.ToString());
        return argv.ToArray();
    }
}

public class JobRun
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public Guid JobId { get; set; }
    public Job? Job { get; set; }

    public TriggerType TriggerType { get; set; }
    public RunStatus Status { get; set; } = RunStatus.Pending;
    public int? ExitCode { get; set; }
    public string? ErrorMessage { get; set; }

    public DateTime StartedAt { get; set; } = DateTime.UtcNow;
    public DateTime? FinishedAt { get; set; }
    public string LogFilePath { get; set; } = string.Empty;
}
