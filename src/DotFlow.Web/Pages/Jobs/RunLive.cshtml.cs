using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using DotFlow.Data;
using DotFlow.Data.Entities;

namespace DotFlow.Web.Pages.Jobs;

public class RunLiveModel : PageModel
{
    private readonly DotFlowDbContext _db;

    public RunLiveModel(DotFlowDbContext db) => _db = db;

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
        _tz = DotFlow.Core.Scheduling.DotFlowEngine.ResolveTimeZone(Job.TimeZoneId);
        return Page();
    }
}
