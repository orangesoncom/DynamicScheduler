using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Pages.Jobs;

public class EditModel : PageModel
{
    private readonly SchedulerDbContext _db;
    private readonly SchedulerEngine _engine;
    private readonly ILogger<EditModel> _logger;
    private readonly IWebHostEnvironment _env;

    public EditModel(SchedulerDbContext db, SchedulerEngine engine,
        ILogger<EditModel> logger, IWebHostEnvironment env)
    {
        _db = db;
        _engine = engine;
        _logger = logger;
        _env = env;
    }

    [BindProperty] public Guid Id { get; set; }
    [BindProperty] public string Name { get; set; } = string.Empty;
    [BindProperty] public string CronExpression { get; set; } = string.Empty;
    [BindProperty] public string TimeZoneId { get; set; } = string.Empty;
    [BindProperty] public string Arguments { get; set; } = string.Empty;
    [BindProperty] public string? EnvironmentVariables { get; set; }
    [BindProperty] public string EntryType { get; set; } = "DotnetDll";
    [BindProperty] public string? EntryOS { get; set; }
    [BindProperty] public string? EntryFileName { get; set; }
    [BindProperty] public bool Enabled { get; set; }
    [BindProperty] public int? TimeoutMinutes { get; set; }
    [BindProperty] public IFormFile? Artifact { get; set; }
    [BindProperty] public Guid? TargetDaemonId { get; set; }

    /// <summary>Daftar daemon buat dropdown "jalan di mana".</summary>
    public List<(Guid Id, string Name, bool Online)> Daemons { get; private set; } = new();

    public string? ErrorMessage { get; private set; }
    public Job Job { get; private set; } = null!;

    public async Task<IActionResult> OnGetAsync(Guid id)
    {
        var job = await _db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == id);
        if (job is null) return NotFound();
        Job = job;

        Id = job.Id; Name = job.Name; CronExpression = job.CronExpression;
        TimeZoneId = job.TimeZoneId; Arguments = job.Arguments;
        EnvironmentVariables = job.EnvironmentVariables;
        EntryType = job.EntryType.ToString(); EntryOS = job.EntryOS;
        EntryFileName = job.EntryFileName; Enabled = job.Enabled;
        TimeoutMinutes = job.TimeoutMinutes;
        TargetDaemonId = job.TargetDaemonId;

        Daemons = _db.Daemons.AsNoTracking()
            .OrderBy(d => d.Name)
            .ToList()
            .Select(d => (d.Id, d.Name, DateTime.UtcNow - d.LastSeenAt < TimeSpan.FromSeconds(30)))
            .ToList();
        return Page();
    }

    public async Task<IActionResult> OnPostAsync()
    {
        var job = await _db.Jobs.FirstOrDefaultAsync(j => j.Id == Id);
        if (job is null) return NotFound();
        Job = job;

        if (string.IsNullOrWhiteSpace(Name)) return Error("Name is required");
        if (!SchedulerEngine.IsValidCron(CronExpression)) return Error($"Invalid cron expression: '{CronExpression}'");

        job.Name = Name;
        job.CronExpression = CronExpression;
        job.TimeZoneId = string.IsNullOrWhiteSpace(TimeZoneId) ? "Asia/Jakarta" : TimeZoneId;
        job.Arguments = Arguments ?? string.Empty;
        job.EnvironmentVariables = string.IsNullOrWhiteSpace(EnvironmentVariables) ? "{}" : EnvironmentVariables;
        if (System.Enum.TryParse<EntryType>(EntryType, ignoreCase: true, out var et)) job.EntryType = et;
        job.EntryOS = string.IsNullOrWhiteSpace(EntryOS) ? null : EntryOS;
        if (!string.IsNullOrWhiteSpace(EntryFileName)) job.EntryFileName = EntryFileName;
        job.Enabled = Enabled;
        job.TimeoutMinutes = TimeoutMinutes > 0 ? TimeoutMinutes : null;
        job.TargetDaemonId = TargetDaemonId; // null = lokal, terisi = remote di daemon itu
        job.UpdatedAt = DateTime.UtcNow;

        // Ganti artifact (opsional)
        if (Artifact is { Length: > 0 })
        {
            try
            {
                var (artifactPath, _) = await Scheduler.Web.Api.ArtifactStore.ExtractZipAsync(Artifact, job.Id, _env, _logger, replace: true);
                job.ArtifactPath = artifactPath;
            }
            catch (Exception ex)
            {
                return Error($"Invalid artifact: {ex.Message}");
            }
        }

        var entryFullPath = Path.Combine(_env.ContentRootPath, "data", "artifacts", job.ArtifactPath, job.EntryFileName);
        if (!System.IO.File.Exists(entryFullPath))
            return Error($"Entry file '{job.EntryFileName}' not found in artifact folder.");

        await _db.SaveChangesAsync();

        // Reschedule dinamis
        if (job.Enabled) _engine.ScheduleJob(job.Id, "edited");
        else _engine.UnscheduleJob(job.Id);

        return RedirectToPage("/Jobs/Detail", new { id = job.Id });
    }

    private IActionResult Error(string message)
    {
        ErrorMessage = message;
        return Page();
    }
}
