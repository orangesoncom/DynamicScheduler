using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Core.Daemons;

/// <summary>
/// Sweeper run remote yatim: run Pending/Running yang daemon-nya udah offline/hilang
/// bakal nyangkut selamanya (daemon gak akan pernah lapor run-complete). Background
/// service ini mark mereka Failed dengan pesan jelas.
///
/// Grace period: daemon boleh sempet bolong heartbeat beberapa detik (network glitch),
/// jadi run baru dianggep yatim kalau umurnya > OnlineWindow + margin.
/// Sengaja gak pake query Join/LINQ kompleks — fetch polos + filter di memory,
/// biar gak kena masalah translasi EF. Dan gak pernah biarin exception bunuh host.
/// </summary>
public class RemoteRunSweeper : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<RemoteRunSweeper> _logger;

    /// <summary>Run harus seumur ini dulu sebelum dianggep yatim (di luar window online daemon).</summary>
    private static readonly TimeSpan GracePeriod = TimeSpan.FromSeconds(30);

    public RemoteRunSweeper(IServiceScopeFactory scopeFactory, ILogger<RemoteRunSweeper> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(15));
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                try { await SweepAsync(stoppingToken); }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex)
                {
                    // Sweeper itu maintenance, bukan jalur kritis — gak boleh bunuh host.
                    _logger.LogError(ex, "Sweeper run remote gagal (dicoba lagi di tick berikutnya)");
                }
            }
        }
        catch (OperationCanceledException) { /* shutdown */ }
    }

    internal async Task SweepAsync(CancellationToken ct)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        var engine = scope.ServiceProvider.GetRequiredService<SchedulerEngine>();

        // Fetch polos: run remote yang masih aktif
        var activeRemoteRuns = await db.JobRuns.AsNoTracking()
            .Where(r => (r.Status == RunStatus.Pending || r.Status == RunStatus.Running)
                        && r.ExecutedOnDaemonId != null)
            .Select(r => new { r.Id, r.StartedAt, r.ExecutedOnDaemonId })
            .ToListAsync(ct);
        if (activeRemoteRuns.Count == 0) return;

        // Status daemon di-resolve di memory (daftar daemon kecil)
        var daemonIds = activeRemoteRuns.Select(r => r.ExecutedOnDaemonId!.Value).Distinct().ToList();
        var daemons = await db.Daemons.AsNoTracking()
            .Where(d => daemonIds.Contains(d.Id))
            .ToDictionaryAsync(d => d.Id, ct);
        var now = DateTime.UtcNow;

        foreach (var r in activeRemoteRuns)
        {
            var daemonId = r.ExecutedOnDaemonId!.Value;

            // Kasus 1: daemon-nya udah kehapus → yatim, mark Failed langsung via DB
            if (!daemons.TryGetValue(daemonId, out var daemon))
            {
                _logger.LogWarning("Run remote {Run} yatim (daemon {Daemon} sudah dihapus) — mark Failed", r.Id, daemonId);
                await db.JobRuns.Where(x => x.Id == r.Id && (x.Status == RunStatus.Pending || x.Status == RunStatus.Running))
                    .ExecuteUpdateAsync(x => x
                        .SetProperty(x => x.Status, RunStatus.Failed)
                        .SetProperty(x => x.ErrorMessage, "Daemon-nya dihapus saat run ini berjalan.")
                        .SetProperty(x => x.FinishedAt, now), ct);
                continue;
            }

            // Kasus 2: daemon offline + run udah lewat grace period → finalize via engine
            // (engine yang cleanup _remoteRuns + overlap guard dengan konsisten)
            if (now - daemon.LastSeenAt >= DaemonRegistry.OnlineWindow
                && now - r.StartedAt >= GracePeriod)
            {
                var idle = Math.Round((now - daemon.LastSeenAt).TotalSeconds);
                _logger.LogWarning("Run remote {Run} yatim (daemon {Daemon} offline {Idle}s) — mark Failed", r.Id, daemon.Name, idle);
                var ok = await engine.FinalizeRemoteRunAsync(r.Id, RunStatus.Failed, null,
                    $"Daemon '{daemon.Name}' offline ({idle}s) saat run ini masih berjalan.");
                if (!ok)
                {
                    // Run-nya bukan punya instance engine ini (mis. sisa restart) — tandain langsung di DB
                    await db.JobRuns.Where(x => x.Id == r.Id && (x.Status == RunStatus.Pending || x.Status == RunStatus.Running))
                        .ExecuteUpdateAsync(x => x
                            .SetProperty(x => x.Status, RunStatus.Failed)
                            .SetProperty(x => x.ErrorMessage, $"Daemon '{daemon.Name}' offline saat run ini berjalan.")
                            .SetProperty(x => x.FinishedAt, now), ct);
                }
            }
        }
    }
}
