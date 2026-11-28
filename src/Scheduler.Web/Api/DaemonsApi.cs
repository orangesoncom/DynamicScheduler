using Microsoft.EntityFrameworkCore;
using Scheduler.Core;
using Scheduler.Core.Daemons;
using Scheduler.Core.Scheduling;
using Scheduler.Core.Streaming;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Api;

/// <summary>
/// Endpoint seputar daemon:
///   - /api/daemons*        → buat admin/UI (register, list, delete, run remote manual)
///   - /api/daemon/*        → buat daemon-nya sendiri, wajib header X-Daemon-Token
/// </summary>
public static class DaemonsApi
{
    private const string TokenHeader = "X-Daemon-Token";

    // ================= Admin endpoints =================

    /// <summary>Register daemon baru → token mentah di-return SEKALI doang (DB cuma nyimpen hash).</summary>
    public static async Task<IResult> Register(HttpRequest request, DaemonRegistry daemons, SchedulerDbContext db)
    {
        var body = await request.ReadFromJsonAsync<RegisterRequest>();
        var name = body?.Name?.Trim();
        if (string.IsNullOrWhiteSpace(name))
            return Results.BadRequest(new { error = "name is required (mis. 'server-b')" });

        // Nama harus unique biar dropdown & badge gak ambigu
        var nameNorm = name.ToLowerInvariant();
        if (await db.Daemons.AnyAsync(d => d.Name.ToLower() == nameNorm))
            return Results.Conflict(new { error = $"Daemon name '{name}' sudah dipakai." });

        var (daemon, token) = await daemons.RegisterAsync(name, body?.AgentInfo);
        return Results.Created($"/api/daemons/{daemon.Id}", new
        {
            daemon.Id,
            daemon.Name,
            daemon.CreatedAt,
            // PENTING: token cuma muncul di respons ini. Kalau hilang, revoke & register ulang.
            token,
            warning = "Simpan token ini sekarang — tidak akan ditampilkan lagi."
        });
    }

    private sealed record RegisterRequest(string? Name, string? AgentInfo);

    /// <summary>List daemon + status online/offline + jumlah job yang target dia.</summary>
    public static IResult GetAll(SchedulerDbContext db)
    {
        var daemonIds = db.Daemons.AsNoTracking().Select(d => d.Id).ToList();
        var jobCounts = db.Jobs.AsNoTracking()
            .Where(j => j.TargetDaemonId != null)
            .GroupBy(j => j.TargetDaemonId!.Value)
            .ToDictionary(g => g.Key, g => g.Count());

        var daemons = db.Daemons.AsNoTracking()
            .OrderBy(d => d.Name)
            .Select(d => new
            {
                d.Id, d.Name, d.AgentInfo, d.CreatedAt, d.LastSeenAt
            })
            .ToList()
            .Select(d => new
            {
                d.Id, d.Name, d.AgentInfo, d.CreatedAt, d.LastSeenAt,
                online = DateTime.UtcNow - d.LastSeenAt < DaemonRegistry.OnlineWindow,
                jobCount = jobCounts.GetValueOrDefault(d.Id)
            });
        return Results.Ok(daemons);
    }

    public static async Task<IResult> Delete(Guid id, DaemonRegistry daemons, SchedulerDbContext db, SchedulerEngine engine)
    {
        var daemon = db.Daemons.FirstOrDefault(d => d.Id == id);
        if (daemon is null) return Results.NotFound();

        // Job yang target daemon ini fallback jalan lokal (FK-nya SetNull)
        await db.Jobs.Where(j => j.TargetDaemonId == id).ExecuteUpdateAsync(s => s.SetProperty(j => j.TargetDaemonId, (Guid?)null));
        db.Daemons.Remove(daemon);
        await db.SaveChangesAsync();

        daemons.RemoveDaemon(id); // matiin antrean komandonya; token jadi invalid otomatis (hash-nya udah gak ada)
        return Results.NoContent();
    }

    // ================= Daemon endpoints (auth via X-Daemon-Token) =================

    /// <summary>
    /// Heartbeat + long-poll komando. Daemon panggil ini berulang (poll 25s); sekalian jadi penanda hidup.
    /// Body: { agentInfo?: "linux-x64/net10.0" }
    /// Respons: array komando (bisa kosong kalau gak ada yang nunggu).
    /// </summary>
    public static async Task<IResult> Heartbeat(
        HttpRequest request, DaemonRegistry daemons, SchedulerDbContext db)
    {
        var daemon = await AuthorizeAsync(request, daemons, db);
        if (daemon is null) return Results.Unauthorized();

        HeartbeatRequest? body = null;
        try { body = await request.ReadFromJsonAsync<HeartbeatRequest>(); } catch { /* body opsional */ }

        // Long-poll 25 detik: komando langsung balik, gak ada komando = balik kosong pas timeout
        var commands = await daemons.HeartbeatAsync(daemon.Id, body?.AgentInfo, TimeSpan.FromSeconds(25));
        return Results.Ok(commands);
    }

    private sealed record HeartbeatRequest(string? AgentInfo);

    /// <summary>Download artifact zip job (daemon pull sebelum eksekusi). Wajib token.</summary>
    public static async Task<IResult> DownloadArtifact(
        Guid jobId, HttpRequest request, DaemonRegistry daemons, SchedulerDbContext db, IWebHostEnvironment env)
    {
        var daemon = await AuthorizeAsync(request, daemons, db);
        if (daemon is null) return Results.Unauthorized();

        var job = await db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == jobId);
        if (job is null) return Results.NotFound(new { error = "job not found" });

        var path = Path.Combine(env.ContentRootPath, "data", "artifacts", job.ArtifactPath + ".zip");
        // Zip asli gak di-retain pas upload — jadi zip-in folder artifact on-the-fly. Sederhana & selalu works.
        var dir = Path.Combine(env.ContentRootPath, "data", "artifacts", job.ArtifactPath);
        if (!Directory.Exists(dir)) return Results.NotFound(new { error = "artifact not found" });
        var tempZip = Path.Combine(Path.GetTempPath(), $"artifact-{job.Id}-{Guid.NewGuid():N}.zip");
        try
        {
            System.IO.Compression.ZipFile.CreateFromDirectory(dir, tempZip);
            var bytes = await File.ReadAllBytesAsync(tempZip);
            return Results.File(bytes, "application/zip", fileDownloadName: $"{job.Name}.zip");
        }
        finally
        {
            try { File.Delete(tempZip); } catch { /* usaha terbaik */ }
        }
    }

    /// <summary>Daemon kirim batch log lines (stdout/stderr) → append ke file log + relay ke SSE subscriber.</summary>
    public static async Task<IResult> UploadLogs(
        HttpRequest request, DaemonRegistry daemons, SchedulerDbContext db, RunRegistry registry,
        IWebHostEnvironment env, ILogger<Program> logger)
    {
        var daemon = await AuthorizeAsync(request, daemons, db);
        if (daemon is null) return Results.Unauthorized();

        var batch = await request.ReadFromJsonAsync<LogBatch>();
        if (batch is null || batch.RunId == Guid.Empty || batch.Lines is null)
            return Results.BadRequest(new { error = "runId and lines are required" });

        // Cari run buat tahu log file-nya
        var run = await db.JobRuns.FirstOrDefaultAsync(r => r.Id == batch.RunId);
        if (run is null) return Results.NotFound(new { error = "run not found" });

        // Run remote masih Pending sampai daemon lapor bukti hidup pertama (log pertama)
        // → anggep proses udah jalan. Tanpa ini status di DB nyangkut Pending sampe selesai.
        if (run.Status == RunStatus.Pending)
            run.Status = RunStatus.Running;

        var logFile = Path.Combine(env.ContentRootPath, run.LogFilePath);
        Directory.CreateDirectory(Path.GetDirectoryName(logFile)!);

        var sb = new System.Text.StringBuilder();
        foreach (var line in batch.Lines)
        {
            sb.AppendLine(line.Text);
            registry.Publish(batch.RunId, new RunEvent(batch.RunId, RunEventType.Log, line.Text, line.IsError));
        }
        await File.AppendAllTextAsync(logFile, sb.ToString());
        await db.SaveChangesAsync(); // persist status Pending → Running (kalau ke-change)

        return Results.Ok(new { accepted = batch.Lines.Count });
    }

    private sealed record LogBatch(Guid RunId, List<LogLine> Lines);
    private sealed record LogLine(string Text, bool IsError);

    /// <summary>Daemon lapor run selesai (exit code / status). Orchestrator finalize di sini.</summary>
    public static async Task<IResult> RunComplete(
        HttpRequest request, DaemonRegistry daemons, SchedulerDbContext db, SchedulerEngine engine)
    {
        var daemon = await AuthorizeAsync(request, daemons, db);
        if (daemon is null) return Results.Unauthorized();

        var body = await request.ReadFromJsonAsync<RunCompleteRequest>();
        if (body is null || body.RunId == Guid.Empty)
            return Results.BadRequest(new { error = "runId is required" });

        var status = body.Status?.ToLowerInvariant() switch
        {
            "success" => RunStatus.Success,
            "cancelled" => RunStatus.Cancelled,
            "timeout" => RunStatus.Timeout,
            _ => RunStatus.Failed
        };

        var ok = await engine.FinalizeRemoteRunAsync(body.RunId, status, body.ExitCode, body.ErrorMessage);
        return ok ? Results.Ok(new { accepted = true }) : Results.NotFound(new { error = "run not found or already final" });
    }

    private sealed record RunCompleteRequest(Guid RunId, string? Status, int? ExitCode, string? ErrorMessage);

    // ---------- helper auth ----------

    private static async Task<Data.Entities.Daemon?> AuthorizeAsync(
        HttpRequest request, DaemonRegistry daemons, SchedulerDbContext db)
    {
        if (!request.Headers.TryGetValue(TokenHeader, out var values)) return null;
        return await daemons.FindByTokenAsync(values.ToString());
    }
}
