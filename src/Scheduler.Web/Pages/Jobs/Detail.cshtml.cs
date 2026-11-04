using Cronos;
using Cronos;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Scheduling;
using Scheduler.Core.Streaming;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Pages.Jobs;

public class DetailModel : PageModel
{
    private readonly SchedulerDbContext _db;
    private readonly SchedulerEngine _engine;

    public DetailModel(SchedulerDbContext db, SchedulerEngine engine)
    {
        _db = db;
        _engine = engine;
    }

    public Job Job { get; private set; } = null!;
    public List<JobRun> RecentRuns { get; private set; } = new();
    public bool IsRunning { get; private set; }
    public ActiveRunInfo? ActiveRun { get; private set; }
    public List<string> NextOccurrencesLocal { get; private set; } = new();

    private TimeZoneInfo _tz = TimeZoneInfo.Utc;

    public string LocalTime(DateTime utc) =>
        TimeZoneInfo.ConvertTime(DateTime.SpecifyKind(utc, DateTimeKind.Utc), _tz).ToString("yyyy-MM-dd HH:mm:ss");

    public async Task<IActionResult> OnGetAsync(Guid id)
    {
        var job = await _db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == id);
        if (job is null) return NotFound();
        Job = job;
        _tz = SchedulerEngine.ResolveTimeZone(job.TimeZoneId);

        RecentRuns = await _db.JobRuns.AsNoTracking()
            .Where(r => r.JobId == id)
            .OrderByDescending(r => r.StartedAt)
            .Take(20)
            .ToListAsync();

        ActiveRun = _engine.Registry.GetActiveRun(id);
        IsRunning = ActiveRun is not null;

        try
        {
            var expr = CronExpression.Parse(job.CronExpression, CronFormat.IncludeSeconds);
            var cursor = DateTime.UtcNow;
            for (var i = 0; i < 3; i++)
            {
                // GetNextOccurrence(fromUtc, zone) returns a UTC instant — convert to the
                // job's zone for display (the card is labeled "Upcoming Runs (tz)").
                var nextUtc = expr.GetNextOccurrence(cursor, _tz);
                if (nextUtc is null) break;
                NextOccurrencesLocal.Add(
                    TimeZoneInfo.ConvertTime(DateTime.SpecifyKind(nextUtc.Value, DateTimeKind.Utc), _tz)
                        .ToString("yyyy-MM-dd HH:mm:ss"));
                cursor = nextUtc.Value.AddSeconds(1);
            }
        }
        catch { /* invalid cron — leave empty */ }

        return Page();
    }

    /// <summary>Manual run from the UI: redirects to the run's live log page.</summary>
    public async Task<IActionResult> OnPostRunAsync(Guid id)
    {
        var job = await _db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == id);
        if (job is null) return NotFound();

        try
        {
            var run = await _engine.StartRunAsync(job, TriggerType.Manual);
            return RedirectToPage("/Jobs/RunLive", new { runId = run.Id });
        }
        catch (JobRunningException)
        {
            TempData["FlashError"] = "Job is currently running — cannot start a new run until it finishes.";
            return RedirectToPage(new { id });
        }
    }
}
