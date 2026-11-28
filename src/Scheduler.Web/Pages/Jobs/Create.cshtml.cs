using System.Globalization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Pages.Jobs;

public class CreateModel : PageModel
{
    private readonly SchedulerDbContext _db;
    private readonly SchedulerEngine _engine;
    private readonly ILogger<CreateModel> _logger;
    private readonly IWebHostEnvironment _env;

    public CreateModel(SchedulerDbContext db, SchedulerEngine engine,
        ILogger<CreateModel> logger, IWebHostEnvironment env)
    {
        _db = db;
        _engine = engine;
        _logger = logger;
        _env = env;
    }

    [BindProperty] public string Name { get; set; } = string.Empty;
    [BindProperty] public string CronExpression { get; set; } = "*/10 * * * * *";
    [BindProperty] public string TimeZoneId { get; set; } = "Asia/Jakarta";
    [BindProperty] public string Arguments { get; set; } = string.Empty;
    [BindProperty] public string? EnvironmentVariables { get; set; }
    [BindProperty] public string EntryType { get; set; } = "DotnetDll";
    [BindProperty] public string? EntryOS { get; set; }
    [BindProperty] public string? EntryFileName { get; set; }
    [BindProperty] public bool Enabled { get; set; } = true;
    [BindProperty] public int? TimeoutMinutes { get; set; }
    [BindProperty] public IFormFile? Artifact { get; set; }
    [BindProperty] public Guid? TargetDaemonId { get; set; }

    /// <summary>Daftar daemon buat dropdown "jalan di mana". Diisi di OnGet.</summary>
    public List<(Guid Id, string Name, bool Online)> Daemons { get; private set; } = new();

    public string? ErrorMessage { get; private set; }

    public void OnGet()
    {
        Daemons = _db.Daemons.AsNoTracking()
            .OrderBy(d => d.Name)
            .ToList()
            .Select(d => (d.Id, d.Name, DateTime.UtcNow - d.LastSeenAt < TimeSpan.FromSeconds(30)))
            .ToList();
    }

    public async Task<IActionResult> OnPostAsync()
    {
        if (string.IsNullOrWhiteSpace(Name)) return Error("Name is required");
        if (!SchedulerEngine.IsValidCron(CronExpression)) return Error($"Invalid cron expression: '{CronExpression}'");
        if (Artifact is null || Artifact.Length == 0) return Error("Artifact zip is required");

        var job = new Job
        {
            Name = Name,
            CronExpression = CronExpression,
            TimeZoneId = string.IsNullOrWhiteSpace(TimeZoneId) ? "Asia/Jakarta" : TimeZoneId,
            Arguments = Arguments ?? string.Empty,
            EnvironmentVariables = string.IsNullOrWhiteSpace(EnvironmentVariables) ? "{}" : EnvironmentVariables,
            EntryType = System.Enum.TryParse<Data.Entities.EntryType>(EntryType, ignoreCase: true, out var et) ? et : Data.Entities.EntryType.DotnetDll,
            EntryOS = string.IsNullOrWhiteSpace(EntryOS) ? null : EntryOS,
            Enabled = Enabled,
            TimeoutMinutes = TimeoutMinutes > 0 ? TimeoutMinutes : null,
            EntryFileName = EntryFileName ?? string.Empty,
            TargetDaemonId = TargetDaemonId
        };

        try
        {
            var (artifactPath, _) = await Scheduler.Web.Api.ArtifactStore.ExtractZipAsync(Artifact, job.Id, _env, _logger);
            job.ArtifactPath = artifactPath;
        }
        catch (Exception ex)
        {
            return Error($"Invalid artifact: {ex.Message}");
        }

        var entryFullPath = Path.Combine(_env.ContentRootPath, "data", "artifacts", job.ArtifactPath, job.EntryFileName);
        if (!System.IO.File.Exists(entryFullPath))
            return Error($"Entry file '{job.EntryFileName}' not found in the uploaded zip.");

        _db.Jobs.Add(job);
        await _db.SaveChangesAsync();

        if (job.Enabled) _engine.ScheduleJob(job.Id, "created");

        return RedirectToPage("/Jobs/Detail", new { id = job.Id });
    }

    private IActionResult Error(string message)
    {
        ErrorMessage = message;
        return Page();
    }
}
