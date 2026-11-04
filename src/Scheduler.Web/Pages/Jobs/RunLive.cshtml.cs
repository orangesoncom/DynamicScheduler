using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Pages.Jobs;

public class RunLiveModel : PageModel
{
    private readonly SchedulerDbContext _db;

    public RunLiveModel(SchedulerDbContext db) => _db = db;

    public JobRun Run { get; private set; } = null!;
    public Job Job { get; private set; } = null!;
    private TimeZoneInfo _tz = TimeZoneInfo.Utc;

    public string LocalTime(DateTime utc) =>
        TimeZoneInfo.ConvertTime(DateTime.SpecifyKind(utc, DateTimeKind.Utc), _tz).ToString("yyyy-MM-dd HH:mm:ss");

    public async Task<IActionResult> OnGetAsync(Guid runId)
    {
        var run = await _db.JobRuns.AsNoTracking().FirstOrDefaultAsync(r => r.Id == runId);
        if (run is null) return NotFound();
        Run = run;
        Job = await _db.Jobs.AsNoTracking().FirstAsync(j => j.Id == run.JobId);
        _tz = Scheduler.Core.Scheduling.SchedulerEngine.ResolveTimeZone(Job.TimeZoneId);
        return Page();
    }
}
