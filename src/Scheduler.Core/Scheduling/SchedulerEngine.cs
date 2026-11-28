using System.Collections.Concurrent;
using Cronos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Scheduler.Core.Daemons;
using Scheduler.Core.Execution;
using Scheduler.Core.Streaming;
using Scheduler.Data;
using Scheduler.Data.Entities;
using Microsoft.EntityFrameworkCore;

namespace Scheduler.Core.Scheduling;

/// <summary>
/// Engine scheduler dinamis.
/// - Satu timer per job yang enabled (timer-nya independen => job beda jalan PARALEL).
/// - Serial-per-job: run baru (cron maupun manual) ditolak/di-skip selama job yang sama masih punya run aktif.
/// - Dinamis: job bisa ditambah/diedit/di-disable pas runtime tanpa restart.
/// - Remote execution: job dengan TargetDaemonId di-dispatch ke daemon (proses jalan di server daemon,
///   log & status tetap dikelola di sini — orchestrator tetap sumber kebenaran).
/// </summary>
public class SchedulerEngine : IDisposable
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ProcessRunner _runner;
    private readonly RunRegistry _registry;
    private readonly DaemonRegistry _daemons;
    private readonly ILogger<SchedulerEngine> _logger;
    private readonly ILoggerFactory _loggerFactory;

    private sealed class JobTimer : IDisposable
    {
        public Guid JobId;
        public Timer? Timer;
        public int Generation;
        public void Dispose() => Timer?.Dispose();
    }

    private readonly ConcurrentDictionary<Guid, JobTimer> _timers = new();
    private readonly ConcurrentDictionary<Guid, CancellationTokenSource> _runCts = new();
    // runId -> daemonId: run remote yang lagi jalan (buat routing cancel ke daemon yang bener)
    private readonly ConcurrentDictionary<Guid, Guid> _remoteRuns = new();

    public SchedulerEngine(
        IServiceScopeFactory scopeFactory,
        ProcessRunner runner,
        RunRegistry registry,
        DaemonRegistry daemons,
        ILogger<SchedulerEngine> logger,
        ILoggerFactory loggerFactory)
    {
        _scopeFactory = scopeFactory;
        _runner = runner;
        _registry = registry;
        _daemons = daemons;
        _logger = logger;
        _loggerFactory = loggerFactory;
    }

    // ============ Siklus hidup ============

    public async Task StartAsync()
    {
        // Bersihin orphan: run yang nyangkut "Running/Pending" di DB udah pasti mati —
        // prosesnya ikut mati bareng instance scheduler sebelumnya. Ditandain biar
        // tampilan status/log tetap jujur.
        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
            var interrupted = await db.JobRuns
                .Where(r => r.Status == RunStatus.Running || r.Status == RunStatus.Pending)
                .ExecuteUpdateAsync(s => s
                    .SetProperty(r => r.Status, RunStatus.Cancelled)
                    .SetProperty(r => r.ErrorMessage, "Interrupted: scheduler stopped/restarted while this run was in progress")
                    .SetProperty(r => r.FinishedAt, DateTime.UtcNow));
            if (interrupted > 0)
                _logger.LogWarning("Marked {Count} orphaned run(s) as Cancelled from previous scheduler instance", interrupted);
        }

        using var scope2 = _scopeFactory.CreateScope();
        var db2 = scope2.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        var enabledJobIds = await db2.Jobs.AsNoTracking()
            .Where(j => j.Enabled)
            .Select(j => j.Id)
            .ToListAsync();

        foreach (var id in enabledJobIds)
            ScheduleJob(id, reason: "startup");

        _logger.LogInformation("Scheduler started, {Count} enabled job(s) scheduled", enabledJobIds.Count);
    }

    public void Dispose()
    {
        foreach (var t in _timers.Values) t.Dispose();
        _timers.Clear();
        foreach (var cts in _runCts.Values) cts.Cancel();
    }

    // ============ Scheduling dinamis ============

    /// <summary>(Re)schedule sebuah job — batalin timer lama, hitung occurrence berikutnya, pasang yang baru.
    /// Dipanggil saat startup, create/edit/enable, dan setiap kali sebuah run selesai.</summary>
    public void ScheduleJob(Guid jobId, string reason)
    {
        var timer = _timers.AddOrUpdate(jobId,
            _ => new JobTimer { JobId = jobId },
            (_, existing) => { existing.Generation++; return existing; });

        // Simpen generation buat deteksi callback yang udah basi
        var generation = timer.Generation;
        timer.Timer?.Dispose();

        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        var job = db.Jobs.AsNoTracking().FirstOrDefault(j => j.Id == jobId);
        if (job is null || !job.Enabled)
        {
            _timers.TryRemove(jobId, out _);
            _logger.LogInformation("Job {JobId} removed from schedule ({Reason})", jobId, reason);
            return;
        }

        var next = ComputeNextOccurrence(job.CronExpression, job.TimeZoneId);
        if (next is null)
        {
            _timers.TryRemove(jobId, out _);
            _logger.LogError("Job {Job} has invalid cron '{Cron}' — unscheduled", job.Name, job.CronExpression);
            return;
        }

        // Persist next run buat tampilan
        job.NextRunAt = next;
        db.Jobs.Where(j => j.Id == jobId).ExecuteUpdate(s => s.SetProperty(j => j.NextRunAt, next));

        var delay = next.Value - DateTime.UtcNow;
        if (delay < TimeSpan.Zero) delay = TimeSpan.Zero;

        _logger.LogInformation("Job {Job} scheduled ({Reason}) in {Delay} => {Next} (cron: {Cron})",
            job.Name, reason, delay, next, job.CronExpression);

        timer.Timer = new Timer(_ => OnTimerTick(jobId, generation), null, delay, Timeout.InfiniteTimeSpan);
    }

    public void UnscheduleJob(Guid jobId)
    {
        if (_timers.TryRemove(jobId, out var timer)) timer.Dispose();
        _logger.LogInformation("Job {JobId} unscheduled", jobId);
    }

    private void OnTimerTick(Guid jobId, int generation)
    {
        // Abaikan tick basi dari generation yang udah di-cancel
        if (!_timers.TryGetValue(jobId, out var timer) || timer.Generation != generation)
            return;

        // Fire and forget — run-nya full async jadi job/timer lain gak pernah keblokir.
        // Safety net: kegagalan yang gak ke-handle di tick (DB ngadat, throw aneh) di-log dan
        // jadwal di-re-arm di `finally`, jadi satu tick jelek gak akan matiin job secara diam-diam.
        _ = Task.Run(async () =>
        {
            try
            {
                await ExecuteCronRunAsync(jobId, generation);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Cron tick failed for job {JobId} — schedule will be re-armed anyway", jobId);
            }
            finally
            {
                TryRearm(jobId, generation);
            }
        });
    }

    /// <summary>
    /// Re-arm timer job setelah cron tick, kecuali ada generation yang lebih baru ke-pasang di sela-sela.
    /// Jalan dari `finally` milik tick — dijamin jalan walau tick-nya sendiri gagal.
    /// Tick yang kelewat di-skip, bukan masuk antrian (re-arm ngehitung occurrence berikutnya dari NOW).
    /// </summary>
    private void TryRearm(Guid jobId, int generation)
    {
        if (!_timers.TryGetValue(jobId, out var t) || t.Generation != generation)
            return; // udah digantikan ScheduleJob yang lebih baru — gak ada yang perlu dilakuin

        try
        {
            ScheduleJob(jobId, "cron-iteration");
        }
        catch (Exception ex)
        {
            // Usaha terakhir: biarin entry timer tetep ada biar job tetap ke-re-arm di
            // startup/enable/edit berikutnya. Jangan pernah lempar throw ke background task.
            _logger.LogError(ex, "Failed to re-arm schedule for job {JobId} after tick", jobId);
        }
    }

    private async Task ExecuteCronRunAsync(Guid jobId, int generation)
    {
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        var job = await db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == jobId);
        if (job is null || !job.Enabled)
        {
            ScheduleJob(jobId, "job-gone");
            return;
        }

        // Serial-per-job: skip kalau job yang sama masih punya run aktif.
        var active = _registry.GetActiveRun(jobId);
        if (active is not null)
        {
            var tzNow = TimeZoneInfo.ConvertTime(DateTime.UtcNow, SchedulerEngine.ResolveTimeZone(job.TimeZoneId));
            _logger.LogWarning("Job {Job} skipped: previous run ({Trigger}) started {At} is still in progress",
                job.Name, active.TriggerType, active.StartedAt);
            PublishLog(jobId, $"[scheduler] Cron tick skipped at {tzNow:HH:mm:ss} — previous run ({active.TriggerType}, started {active.StartedAt:HH:mm:ss} UTC) still in progress");
        }
        else
        {
            await StartRunAsync(job, TriggerType.Cron);
        }

        // Re-arm jalan di `finally` milik pemanggil (TryRearm) — dijamin jalan walau
        // StartRunAsync atau akses DB di atas throw. Tick yang kelewat di-skip,
        // bukan masuk antrian: occurrence berikutnya dihitung dari NOW.
    }

    // ============ Eksekusi run ============

    /// <summary>
    /// Mulai sebuah run untuk job. Lempar <see cref="JobRunningException"/> kalau job yang sama
    /// udah punya run aktif (overlap guard — berlaku buat trigger cron DAN manual).
    /// Job itu independen: job lain yang lagi jalan gak akan keblokir.
    /// </summary>
    public async Task<JobRun> StartRunAsync(Job job, TriggerType trigger)
    {
        var active = _registry.GetActiveRun(job.Id);
        if (active is not null)
            throw new JobRunningException(job.Id, active);

        var runId = Guid.NewGuid();
        // Klaim in-memory atomik (guard kedua lawan race cron tick + request manual)
        var conflict = _registry.TryBeginRun(job.Id, runId, trigger.ToString());
        if (conflict is not null)
            throw new JobRunningException(job.Id, conflict);

        // ---------- Remote execution: dispatch ke daemon ----------
        if (job.TargetDaemonId is { } daemonId)
        {
            // Validasi daemon dulu: harus ada & online. Gagal cepat dengan pesan jelas
            // lebih baik daripada run nyangkut Pending di antrean daemon yang mati.
            await using (var scopeCheck = _scopeFactory.CreateAsyncScope())
            {
                var dbCheck = scopeCheck.ServiceProvider.GetRequiredService<SchedulerDbContext>();
                var daemon = await dbCheck.Daemons.AsNoTracking().FirstOrDefaultAsync(d => d.Id == daemonId);
                if (daemon is null)
                {
                    var runGone = MakeRemoteRun(runId, job, trigger, daemonId);
                    await PersistRunAsync(runGone);
                    _registry.CreateStream(runId);
                    await FailRemoteRunAsync(runGone, job, $"Daemon '{daemonId}' tidak ditemukan (mungkin sudah dihapus).");
                    return runGone;
                }
                if (!DaemonRegistry.IsOnline(daemon))
                {
                    var runOffline = MakeRemoteRun(runId, job, trigger, daemonId);
                    await PersistRunAsync(runOffline);
                    _registry.CreateStream(runId);
                    var since = Math.Round((DateTime.UtcNow - daemon.LastSeenAt).TotalSeconds);
                    await FailRemoteRunAsync(runOffline, job,
                        $"Daemon '{daemon.Name}' offline (last seen {since}s lalu). Nyalakan daemon-nya atau ganti target job.");
                    return runOffline;
                }
            }

            var run = MakeRemoteRun(runId, job, trigger, daemonId);

            // Simpan run dulu, baru enqueue — biar gak ada komando yang ngambang tanpa record DB
            await PersistRunAsync(run);

            _registry.CreateStream(runId); // SSE viewer bisa di-subscribe dari awal
            _remoteRuns[runId] = daemonId;

            var artifactUrl = $"/api/daemon/artifact/{job.Id}";
            var command = DaemonCommand.Run(runId, job.Id, artifactUrl, job.EntryFileName,
                (int)job.EntryType, job.EntryOS, job.Arguments, job.EnvironmentVariables,
                job.TimeZoneId, job.TimeoutMinutes);

            _registry.Publish(runId, new RunEvent(runId, RunEventType.Log,
                $"[scheduler] dispatch ke daemon {daemonId} (menunggu daemon ambil komando)..."));

            if (!_daemons.EnqueueCommand(daemonId, command))
            {
                // Daemon gak ada/gak ke-register → gagal cepat dengan pesan jelas, jangan hang di Pending
                await FailRemoteRunAsync(run, job, $"Daemon {daemonId} tidak ditemukan atau sudah dihapus.");
            }
            return run;
        }

        // ---------- Lokal: jalankan proses di server ini (perilaku lama) ----------
        var runLocal = new JobRun
        {
            Id = runId,
            JobId = job.Id,
            TriggerType = trigger,
            Status = RunStatus.Running,
            StartedAt = DateTime.UtcNow,
            LogFilePath = Path.Combine("data", "logs", $"{runId}.log")
        };

        // Persist run + buka file log-nya
        Directory.CreateDirectory(Path.GetDirectoryName(runLocal.LogFilePath)!);
        var cts = new CancellationTokenSource();
        _runCts[runId] = cts;

        var stream = _registry.CreateStream(runId);

        _ = Task.Run(async () =>
        {
            try
            {
                await using (var scope2 = _scopeFactory.CreateAsyncScope())
                {
                    var db = scope2.ServiceProvider.GetRequiredService<SchedulerDbContext>();
                    db.JobRuns.Add(runLocal);
                    await db.SaveChangesAsync().ConfigureAwait(false);
                }

                var result = await _runner.ExecuteAsync(job, runLocal, _registry, cts.Token).ConfigureAwait(false);

                runLocal.Status = result.Status;
                runLocal.ExitCode = result.ExitCode;
                runLocal.ErrorMessage = result.ErrorMessage;
                runLocal.FinishedAt = DateTime.UtcNow;

                await using (var scope3 = _scopeFactory.CreateAsyncScope())
                {
                    var db = scope3.ServiceProvider.GetRequiredService<SchedulerDbContext>();
                    db.JobRuns.Update(runLocal);
                    await db.SaveChangesAsync().ConfigureAwait(false);
                }

                _registry.Publish(runId, new RunEvent(runId, RunEventType.Exited,
                    Status: result.Status.ToString(), ExitCode: result.ExitCode));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unhandled error executing run {Run} of job {Job}", runId, job.Name);
                runLocal.Status = RunStatus.Failed;
                runLocal.ErrorMessage = ex.Message;
                runLocal.FinishedAt = DateTime.UtcNow;
                try
                {
                    await using var scope4 = _scopeFactory.CreateAsyncScope();
                    var db = scope4.ServiceProvider.GetRequiredService<SchedulerDbContext>();
                    db.JobRuns.Update(runLocal);
                    await db.SaveChangesAsync();
                }
                catch { }
                _registry.Publish(runId, new RunEvent(runId, RunEventType.Exited,
                    Status: RunStatus.Failed.ToString()));
            }
            finally
            {
                // Cleanup gak boleh pernah ngelempar throw keluar dari background task ini —
                // throw di sini bakal bocorin slot overlap-guard (job gak bisa jalan lagi
                // di instance ini) dan muncul sebagai unobserved task exception.
                try
                {
                    _runCts.TryRemove(runId, out _);
                    cts.Dispose();
                    _registry.EndRun(job.Id, runId); // bebasin slotnya; job bisa jalan lagi
                }
                catch (Exception cleanupEx)
                {
                    _logger.LogError(cleanupEx, "Cleanup failed for run {Run} of job {Job}", runId, job.Name);
                }
            }
        });

        return runLocal;
    }

    // ============ Remote run completion (dipanggil dari DaemonApi) ============

    private static JobRun MakeRemoteRun(Guid runId, Job job, TriggerType trigger, Guid daemonId) => new()
    {
        Id = runId,
        JobId = job.Id,
        TriggerType = trigger,
        Status = RunStatus.Pending, // masih nunggu daemon ambil komando
        StartedAt = DateTime.UtcNow,
        ExecutedOnDaemonId = daemonId,
        LogFilePath = Path.Combine("data", "logs", $"{runId}.log")
    };

    private async Task PersistRunAsync(JobRun run)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        db.JobRuns.Add(run);
        await db.SaveChangesAsync();
    }

    /// <summary>
    /// Finalize run remote: update DB, publish Exited ke subscriber SSE, bebasin slot overlap guard.
    /// Dipakai daemon report (run-complete), sweeper (daemon offline), dan cancel-when-offline.
    /// Idempotent: run yang udah final / gak dikenal di-skip.
    /// </summary>
    public async Task<bool> FinalizeRemoteRunAsync(Guid runId, RunStatus status, int? exitCode, string? errorMessage)
    {
        if (!_remoteRuns.TryRemove(runId, out _))
        {
            _logger.LogWarning("Finalize run remote {Run} yang gak dikenal (mungkin udah final)", runId);
            return false;
        }

        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        var run = await db.JobRuns.FirstOrDefaultAsync(r => r.Id == runId);
        if (run is null) return false;

        run.Status = status;
        run.ExitCode = exitCode;
        run.ErrorMessage = errorMessage;
        run.FinishedAt = DateTime.UtcNow;
        await db.SaveChangesAsync();

        _registry.Publish(runId, new RunEvent(runId, RunEventType.Exited,
            Status: status.ToString(), ExitCode: exitCode));
        _registry.EndRun(run.JobId, runId); // bebasin slot overlap guard
        return true;
    }

    /// <summary>Tandain run remote gagal (daemon hilang/ditolak). Publish pesan ke log run juga.</summary>
    private async Task FailRemoteRunAsync(JobRun run, Job job, string reason)
    {
        _registry.Publish(run.Id, new RunEvent(run.Id, RunEventType.Log, $"[scheduler] ERROR: {reason}"));
        run.Status = RunStatus.Failed;
        run.ErrorMessage = reason;
        run.FinishedAt = DateTime.UtcNow;

        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        db.JobRuns.Update(run);
        await db.SaveChangesAsync();

        _registry.Publish(run.Id, new RunEvent(run.Id, RunEventType.Exited,
            Status: RunStatus.Failed.ToString()));
        _remoteRuns.TryRemove(run.Id, out _);
        _registry.EndRun(job.Id, run.Id);
    }

    public async Task<bool> TryCancelRunAsync(Guid runId)
    {
        // Run remote: kalau daemon-nya online → kirim komando cancel (daemon yang KillTree, terus
        // lapor balik via run-complete). Kalau daemon offline → komando gak akan pernah diambil,
        // jadi langsung finalize Cancelled di sini biar gak nyangkut.
        if (_remoteRuns.TryGetValue(runId, out var daemonId))
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
            var daemon = await db.Daemons.AsNoTracking().FirstOrDefaultAsync(d => d.Id == daemonId);

            if (daemon is null || !DaemonRegistry.IsOnline(daemon))
            {
                _logger.LogWarning("Cancel run {Run}: daemon {Daemon} offline — finalize langsung di orchestrator", runId, daemonId);
                await FinalizeRemoteRunAsync(runId, RunStatus.Cancelled, null, "Cancelled: daemon offline saat cancel diminta.");
                return true;
            }

            _logger.LogInformation("Cancelling remote run {Run} via daemon {Daemon}", runId, daemonId);
            return _daemons.EnqueueCommand(daemonId, DaemonCommand.Cancel(runId));
        }

        if (_runCts.TryGetValue(runId, out var cts))
        {
            cts.Cancel();
            return true;
        }
        return false;
    }

    /// <summary>Cancel run aktif dari sebuah job (kalau ada). Dipakai pas job di-disable/di-delete di tengah jalan.</summary>
    public bool TryCancelActiveRun(Guid jobId)
    {
        var active = _registry.GetActiveRun(jobId);
        if (active is null) return false;
        _logger.LogInformation("Cancelling active run {Run} of job {JobId} (job disabled/deleted)", active.RunId, jobId);
        _ = TryCancelRunAsync(active.RunId);
        return true;
    }

    public RunRegistry Registry => _registry;

    // ============ Helper ============

    private void PublishLog(Guid jobId, string message)
    {
        // Best-effort: publish catatan scheduler ke stream run aktif (pesan skip)
        var active = _registry.GetActiveRun(jobId);
        if (active is not null)
            _registry.Publish(active.RunId, new RunEvent(active.RunId, RunEventType.Log, message));
    }

    public static DateTime? ComputeNextOccurrence(string cronExpression, string timeZoneId)
    {
        if (string.IsNullOrWhiteSpace(cronExpression)) return null;
        try
        {
            var expr = CronExpression.Parse(cronExpression, CronFormat.IncludeSeconds);
            var tz = ResolveTimeZone(timeZoneId);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Utc);
            // PENTING: GetNextOccurrence(fromUtc, zone) udah return *instant UTC final* —
            // dia konversi internal dari local time zona balik ke UTC. JANGAN konversi lagi;
            // konversi kedua bakal geser hasilnya sebanyak offset zona (bug busy-loop).
            return expr.GetNextOccurrence(now, tz);
        }
        catch (CronFormatException)
        {
            return null;
        }
    }

    public static bool IsValidCron(string cronExpression)
    {
        try { CronExpression.Parse(cronExpression, CronFormat.IncludeSeconds); return true; }
        catch (CronFormatException) { return false; }
    }

    public static TimeZoneInfo ResolveTimeZone(string timeZoneId)
    {
        try { return TimeZoneInfo.FindSystemTimeZoneById(timeZoneId); }
        catch (TimeZoneNotFoundException)
        {
            // ID gaya Windows di Linux atau sebaliknya — coba konvensi satunya
            try { return TimeZoneInfo.FindSystemTimeZoneById(timeZoneId.Replace(" ", "_")); }
            catch { return TimeZoneInfo.Utc; }
        }
    }

}
