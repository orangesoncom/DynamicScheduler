using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.RazorPages;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Daemons;
using Scheduler.Data;

namespace Scheduler.Web.Pages.Daemons;

public class IndexModel : PageModel
{
    private readonly SchedulerDbContext _db;
    private readonly DaemonRegistry _daemons;

    public IndexModel(SchedulerDbContext db, DaemonRegistry daemons)
    {
        _db = db;
        _daemons = daemons;
    }

    public record DaemonRow(Guid Id, string Name, bool Online, DateTime LastSeenAt, string? AgentInfo, int JobCount);

    public List<DaemonRow> Daemons { get; private set; } = new();
    public string? ErrorMessage { get; private set; }

    // Buat kartu "token sekali liat" sesudah register
    [BindProperty] public string NewDaemonName { get; set; } = string.Empty;
    [BindProperty] public string? NewDaemonInfo { get; set; }
    public string? NewToken { get; private set; }
    public string OrchestratorUrl { get; private set; } = string.Empty;
    public string NewDaemonNameEscaped => NewDaemonName.Replace("'", "");

    public async Task OnGetAsync()
    {
        await LoadAsync();
        OrchestratorUrl = $"{Request.Scheme}://{Request.Host}";
    }

    public async Task<IActionResult> OnPostRegisterAsync()
    {
        var name = NewDaemonName?.Trim();
        if (string.IsNullOrWhiteSpace(name))
        {
            ErrorMessage = "Nama daemon wajib diisi.";
            await LoadAsync();
            return Page();
        }
        var nameNorm = name.ToLowerInvariant();
        if (await _db.Daemons.AnyAsync(d => d.Name.ToLower() == nameNorm))
        {
            ErrorMessage = $"Nama '{name}' udah dipakai daemon lain.";
            await LoadAsync();
            return Page();
        }

        var (daemon, token) = await _daemons.RegisterAsync(name, NewDaemonInfo);
        NewToken = token; // ditampilin sekali di view
        await LoadAsync();
        return Page();
    }

    public async Task<IActionResult> OnPostDeleteAsync(Guid id)
    {
        var daemon = await _db.Daemons.FindAsync(id);
        if (daemon is null) return RedirectToPage();

        // Job yang target daemon ini fallback jalan lokal (sama kayak endpoint API)
        await _db.Jobs.Where(j => j.TargetDaemonId == id)
            .ExecuteUpdateAsync(s => s.SetProperty(j => j.TargetDaemonId, (Guid?)null));
        _db.Daemons.Remove(daemon);
        await _db.SaveChangesAsync();
        _daemons.RemoveDaemon(id);

        return RedirectToPage();
    }

    private async Task LoadAsync()
    {
        var jobCounts = await _db.Jobs.AsNoTracking()
            .Where(j => j.TargetDaemonId != null)
            .GroupBy(j => j.TargetDaemonId!.Value)
            .ToDictionaryAsync(g => g.Key, g => g.Count());

        Daemons = await _db.Daemons.AsNoTracking()
            .OrderBy(d => d.Name)
            .Select(d => new DaemonRow(
                d.Id, d.Name,
                DateTime.UtcNow - d.LastSeenAt < DaemonRegistry.OnlineWindow,
                d.LastSeenAt, d.AgentInfo, 0))
            .ToListAsync();
        Daemons = Daemons.Select(d => d with { JobCount = jobCounts.GetValueOrDefault(d.Id) }).ToList();
    }

    public string RelativeTime(DateTime utc)
    {
        var span = DateTime.UtcNow - utc;
        return span.TotalSeconds switch
        {
            < 60 => $"{(int)span.TotalSeconds}s lalu",
            < 3600 => $"{(int)span.TotalMinutes}m lalu",
            < 86400 => $"{(int)span.TotalHours}j lalu",
            _ => $"{(int)span.TotalDays}h lalu"
        };
    }
}
