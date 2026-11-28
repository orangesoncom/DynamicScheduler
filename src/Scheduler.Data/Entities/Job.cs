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
    public string ArtifactPath { get; set; } = string.Empty;   // relatif ke folder artifacts, mis. "{jobId}"
    public string EntryFileName { get; set; } = string.Empty;  // mis. "SampleJob.dll" atau "SampleJob"
    public EntryType EntryType { get; set; } = EntryType.DotnetDll;
    public string? EntryOS { get; set; }                       // win | linux | osx (cuma buat NativeExecutable)

    // Eksekusi
    public string Arguments { get; set; } = string.Empty;      // string args gaya command-line mentah
    public string EnvironmentVariables { get; set; } = "{}";   // object JSON
    public bool AllowConcurrent { get; set; } = false;
    public bool Enabled { get; set; } = true;
    public int? TimeoutMinutes { get; set; }

    public DateTime? NextRunAt { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime UpdatedAt { get; set; } = DateTime.UtcNow;

    /// <summary>
    /// Daemon target eksekusi. NULL = jalan lokal di server orchestrator (perilaku default),
    /// terisi = proses jalan di daemon itu (remote execution).
    /// </summary>
    public Guid? TargetDaemonId { get; set; }

    [System.Text.Json.Serialization.JsonIgnore]
    public Daemon? TargetDaemon { get; set; }

    [System.Text.Json.Serialization.JsonIgnore]
    public List<JobRun> Runs { get; set; } = new();

    /// <summary>Environment variables yang udah ke-parse.</summary>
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

    /// <summary>Format timestamp UTC ke timezone job ini, mis. "2026-11-04 16:30:05 +07".</summary>
    public string FormatTime(DateTime utc) =>
        TimeZoneInfo.ConvertTime(DateTime.SpecifyKind(utc, DateTimeKind.Utc), GetTimeZone())
            .ToString("yyyy-MM-dd HH:mm:ss");


    /// <summary>
    /// Pecah string Arguments jadi array ala argv.
    /// Support value yang dibungkus kutip ganda (spasi aman), kutip tunggal, dan
    /// kutip yang di-escape (\" atau \') dianggep karakter biasa. INI BUKAN parsing shell:
    /// gak ada variable expansion, gak ada pipe, gak ada command chaining.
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

            // Backslash sebelum kutip = escaped, simpen kutipnya apa adanya
            if (c == '\\' && i + 1 < Arguments.Length && (Arguments[i + 1] == '"' || Arguments[i + 1] == '\''))
            {
                sb.Append(Arguments[++i]);
                continue;
            }

            // Buka / tutup bagian yang dikutip (spasi di dalamnya dijaga utuh)
            if (quote is null && (c == '"' || c == '\'')) { quote = c; continue; }
            if (quote == c) { quote = null; continue; }

            // Spasi di luar kutip = pemisah argumen
            if (quote is null && char.IsWhiteSpace(c))
            {
                if (sb.Length > 0) { argv.Add(sb.ToString()); sb.Clear(); }
                continue;
            }

            sb.Append(c);
        }
        // Kutip gak ketutup: simpen sisanya aja daripada dibuang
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

    /// <summary>Di mana proses ini jalan: null = lokal di orchestrator, terisi = daemon target (buat riwayat run remote).</summary>
    public Guid? ExecutedOnDaemonId { get; set; }
}
