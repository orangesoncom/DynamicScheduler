using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Pages.Jobs;

public class IndexModel : PageModel
{
    private readonly SchedulerDbContext _db;
    private readonly SchedulerEngine _engine;

    public IndexModel(SchedulerDbContext db, SchedulerEngine engine)
    {
        _db = db;
        _engine = engine;
    }

    public List<JobRow> Jobs { get; private set; } = new();

    public record JobRow(
        Guid Id, string Name, string CronExpression, string CronDescription,
        bool Enabled, string? NextRunAtLocal, string? LastRunAtLocal, string? LastTrigger,
        RunStatus? LastStatus, bool IsRunning, string? ActiveTrigger,
        string TimeZoneId, string EntryFileName);

    public void OnGet()
    {
        var jobs = _db.Jobs.AsNoTracking().OrderByDescending(j => j.CreatedAt).ToList();
        var lastRuns = _db.JobRuns.AsNoTracking()
            .GroupBy(r => r.JobId)
            .Select(g => g.OrderByDescending(r => r.StartedAt).First())
            .ToDictionary(r => r.JobId);

        Jobs = jobs.Select(j =>
        {
            lastRuns.TryGetValue(j.Id, out var last);
            var active = _engine.Registry.GetActiveRun(j.Id);
            var tz = SchedulerEngine.ResolveTimeZone(j.TimeZoneId);
            string? Local(DateTime? utc) => utc is null
                ? null
                : TimeZoneInfo.ConvertTime(DateTime.SpecifyKind(utc.Value, DateTimeKind.Utc), tz).ToString("yyyy-MM-dd HH:mm:ss");

            return new JobRow(
                j.Id, j.Name, j.CronExpression, CronDescriber.Describe(j.CronExpression),
                j.Enabled, Local(j.NextRunAt), Local(last?.StartedAt), last?.TriggerType.ToString(),
                last?.Status, active is not null, active?.TriggerType,
                j.TimeZoneId, j.EntryFileName);
        }).ToList();
    }

    public async Task<IActionResult> OnPostToggleAsync(Guid id)
    {
        var job = await _db.Jobs.FirstOrDefaultAsync(j => j.Id == id);
        if (job is null) return NotFound();

        job.Enabled = !job.Enabled;
        job.UpdatedAt = DateTime.UtcNow;
        await _db.SaveChangesAsync();

        if (job.Enabled)
        {
            _engine.ScheduleJob(id, "toggled-on");
        }
        else
        {
            _engine.UnscheduleJob(id);
            _engine.TryCancelActiveRun(id);
        }

        return RedirectToPage();
    }

    public async Task<IActionResult> OnPostDeleteAsync(Guid id)
    {
        var job = await _db.Jobs.FirstOrDefaultAsync(j => j.Id == id);
        if (job is null) return NotFound();

        _engine.UnscheduleJob(id);
        _engine.TryCancelActiveRun(id);
        _db.Jobs.Remove(job);
        await _db.SaveChangesAsync();

        var artifactDir = System.IO.Path.Combine(Directory.GetCurrentDirectory(), "data", "artifacts", job.ArtifactPath);
        if (Directory.Exists(artifactDir)) Directory.Delete(artifactDir, recursive: true);

        return RedirectToPage();
    }
}
