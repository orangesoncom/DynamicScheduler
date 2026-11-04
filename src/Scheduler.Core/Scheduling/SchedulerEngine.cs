using System.Collections.Concurrent;
using Cronos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Scheduler.Core.Execution;
using Scheduler.Core.Streaming;
using Scheduler.Data;
using Scheduler.Data.Entities;
using Microsoft.EntityFrameworkCore;

namespace Scheduler.Core.Scheduling;

/// <summary>
/// The dynamic scheduler engine.
/// - One timer per enabled job (timers are independent => different jobs run in PARALLEL).
/// - Serial-per-job: a new run (cron or manual) is rejected/skipped while the same job still has an active run.
/// - Dynamic: jobs can be added/edited/disabled at runtime without restarting.
/// </summary>
public class SchedulerEngine : IDisposable
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ProcessRunner _runner;
    private readonly RunRegistry _registry;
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

    public SchedulerEngine(
        IServiceScopeFactory scopeFactory,
        ProcessRunner runner,
        RunRegistry registry,
        ILogger<SchedulerEngine> logger,
        ILoggerFactory loggerFactory)
    {
        _scopeFactory = scopeFactory;
        _runner = runner;
        _registry = registry;
        _logger = logger;
        _loggerFactory = loggerFactory;
    }

    // ============ Lifecycle ============

    public async Task StartAsync()
    {
        // Orphan cleanup: runs left "Running/Pending" in the DB are dead — their processes
        // died with the previous scheduler instance. Mark them so status/log views stay honest.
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

    // ============ Dynamic scheduling ============

    /// <summary>(Re)schedule a job — cancels the old timer, computes the next occurrence and arms a new one.
    /// Called on startup, on create/edit/enable, and after each run finishes.</summary>
    public void ScheduleJob(Guid jobId, string reason)
    {
        var timer = _timers.AddOrUpdate(jobId,
            _ => new JobTimer { JobId = jobId },
            (_, existing) => { existing.Generation++; return existing; });

        // Capture generation to detect stale callbacks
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

        // Persist next run for display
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
        // Ignore stale ticks from a cancelled generation
        if (!_timers.TryGetValue(jobId, out var timer) || timer.Generation != generation)
            return;

        // Fire and forget — the run itself is fully async so other jobs/timers are never blocked.
        // Safety net: an unhandled failure in the tick (DB hiccup, unexpected throw) is logged and
        // the schedule is re-armed in `finally`, so one bad tick can never silently kill a job.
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
    /// Re-arms the job's timer after a cron tick, unless a newer generation was scheduled meanwhile.
    /// Runs from the tick's `finally` — guaranteed even when the tick itself failed.
    /// Missed ticks are skipped, not queued (re-arm computes the next occurrence from NOW).
    /// </summary>
    private void TryRearm(Guid jobId, int generation)
    {
        if (!_timers.TryGetValue(jobId, out var t) || t.Generation != generation)
            return; // superseded by a newer ScheduleJob — nothing to do

        try
        {
            ScheduleJob(jobId, "cron-iteration");
        }
        catch (Exception ex)
        {
            // Last resort: keep the timer entry so the job is still re-armed on next
            // startup / enable / edit. Never let this throw into the background task.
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

        // Serial-per-job: skip if this same job still has an active run.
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

        // Re-arm happens in the caller's `finally` (TryRearm) — guaranteed even if
        // the run start or the DB access above throws. Missed ticks are skipped,
        // not queued: the next occurrence is computed from NOW.
    }

    // ============ Run execution ============

    /// <summary>
    /// Starts a run for a job. Throws <see cref="JobRunningException"/> when the same job
    /// already has an active run (overlap guard — applies to cron AND manual triggers alike).
    /// Jobs are independent: another job running does NOT block this one.
    /// </summary>
    public async Task<JobRun> StartRunAsync(Job job, TriggerType trigger)
    {
        var active = _registry.GetActiveRun(job.Id);
        if (active is not null)
            throw new JobRunningException(job.Id, active);

        var runId = Guid.NewGuid();
        // Atomic in-memory claim (second guard against cron tick + manual request racing)
        var conflict = _registry.TryBeginRun(job.Id, runId, trigger.ToString());
        if (conflict is not null)
            throw new JobRunningException(job.Id, conflict);

        var run = new JobRun
        {
            Id = runId,
            JobId = job.Id,
            TriggerType = trigger,
            Status = RunStatus.Running,
            StartedAt = DateTime.UtcNow,
            LogFilePath = Path.Combine("data", "logs", $"{runId}.log")
        };

        // Persist run + open the log file
        Directory.CreateDirectory(Path.GetDirectoryName(run.LogFilePath)!);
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
                    db.JobRuns.Add(run);
                    await db.SaveChangesAsync().ConfigureAwait(false);
                }

                var result = await _runner.ExecuteAsync(job, run, cts.Token).ConfigureAwait(false);

                run.Status = result.Status;
                run.ExitCode = result.ExitCode;
                run.ErrorMessage = result.ErrorMessage;
                run.FinishedAt = DateTime.UtcNow;

                await using (var scope3 = _scopeFactory.CreateAsyncScope())
                {
                    var db = scope3.ServiceProvider.GetRequiredService<SchedulerDbContext>();
                    db.JobRuns.Update(run);
                    await db.SaveChangesAsync().ConfigureAwait(false);
                }

                _registry.Publish(runId, new RunEvent(runId, RunEventType.Exited,
                    Status: result.Status.ToString(), ExitCode: result.ExitCode));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unhandled error executing run {Run} of job {Job}", runId, job.Name);
                run.Status = RunStatus.Failed;
                run.ErrorMessage = ex.Message;
                run.FinishedAt = DateTime.UtcNow;
                try
                {
                    await using var scope4 = _scopeFactory.CreateAsyncScope();
                    var db = scope4.ServiceProvider.GetRequiredService<SchedulerDbContext>();
                    db.JobRuns.Update(run);
                    await db.SaveChangesAsync();
                }
                catch { }
                _registry.Publish(runId, new RunEvent(runId, RunEventType.Exited,
                    Status: RunStatus.Failed.ToString()));
            }
            finally
            {
                // Cleanup must never throw out of this background task — a throw here
                // would leak the overlap-guard slot (job could never run again on
                // this instance) and surface as an unobserved task exception.
                try
                {
                    _runCts.TryRemove(runId, out _);
                    cts.Dispose();
                    _registry.EndRun(job.Id, runId); // free the slot; job can run again
                }
                catch (Exception cleanupEx)
                {
                    _logger.LogError(cleanupEx, "Cleanup failed for run {Run} of job {Job}", runId, job.Name);
                }
            }
        });

        return run;
    }

    public bool TryCancelRun(Guid runId)
    {
        if (_runCts.TryGetValue(runId, out var cts))
        {
            cts.Cancel();
            return true;
        }
        return false;
    }

    /// <summary>Cancels the active run of a job (if any). Used when a job is disabled/deleted mid-run.</summary>
    public bool TryCancelActiveRun(Guid jobId)
    {
        var active = _registry.GetActiveRun(jobId);
        if (active is null) return false;
        _logger.LogInformation("Cancelling active run {Run} of job {JobId} (job disabled/deleted)", active.RunId, jobId);
        return TryCancelRun(active.RunId);
    }

    public RunRegistry Registry => _registry;

    // ============ Helpers ============

    private void PublishLog(Guid jobId, string message)
    {
        // Best-effort: publish a scheduler note to the active run's stream (skip message)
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
            // NOTE: GetNextOccurrence(fromUtc, zone) already returns the *final UTC instant* —
            // it converts internally from the zone's local time back to UTC. Do NOT convert again;
            // a second conversion shifts the result by the zone offset (busy-loop bug).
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
            // Windows-style ID on Linux or vice versa — try the other convention
            try { return TimeZoneInfo.FindSystemTimeZoneById(timeZoneId.Replace(" ", "_")); }
            catch { return TimeZoneInfo.Utc; }
        }
    }

}
