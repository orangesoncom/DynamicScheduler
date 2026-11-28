using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Threading.Channels;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Core.Daemons;

/// <summary>Komando buat daemon: jalanin job atau cancel run.</summary>
public record DaemonCommand(
    Guid CommandId,
    string Type,               // "run" | "cancel"
    Guid RunId,
    Guid JobId,
    // Hanya diisi buat type "run"
    string? ArtifactDownloadUrl, // path relatif di orchestrator; daemon GET dengan token
    string? EntryFileName,
    int EntryType,
    string? EntryOS,
    string? Arguments,
    string? EnvironmentVariables,
    string? TimeZoneId,
    int? TimeoutMinutes,
    Guid? TargetRunId)         // buat type "cancel": run mana yang mau dibunuh
{
    public static DaemonCommand Run(Guid runId, Guid jobId, string artifactUrl, string entryFile,
        int entryType, string? entryOS, string args, string env, string tz, int? timeout) =>
        new(Guid.NewGuid(), "run", runId, jobId,
            ArtifactDownloadUrl: artifactUrl, EntryFileName: entryFile, EntryType: entryType,
            EntryOS: entryOS, Arguments: args, EnvironmentVariables: env,
            TimeZoneId: tz, TimeoutMinutes: timeout, TargetRunId: null);

    public static DaemonCommand Cancel(Guid runId) =>
        new(Guid.NewGuid(), "cancel", runId, Guid.Empty,
            null, null, 0, null, null, null, null, null, TargetRunId: runId);
}

/// <summary>
/// Otak sisi orchestrator buat urusan daemon:
///   - lookup daemon by token hash (auth endpoint /api/daemon/*)
///   - antrean komando in-memory per daemon (long-poll drain dari sini)
///   - heartbeat → LastSeenAt → status Online/Offline
///   - daftar run remote yang lagi jalan per daemon (buat cancel)
/// Semua in-memory — kalau orchestrator restart, daemon tinggal reconnect & poll lagi
/// (run remote yang Pending/Running basi ditandai gagal pas startup, lihat SchedulerEngine).
/// </summary>
public class DaemonRegistry
{
    /// <summary>daemonId → antrean komando yang belum diambil daemon-nya.</summary>
    private readonly ConcurrentDictionary<Guid, Channel<DaemonCommand>> _queues = new();

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<DaemonRegistry> _logger;

    /// <summary>Daemon dianggep online kalau heartbeat terakhir lebih baru dari ini.</summary>
    public static readonly TimeSpan OnlineWindow = TimeSpan.FromSeconds(30);

    public DaemonRegistry(IServiceScopeFactory scopeFactory, ILogger<DaemonRegistry> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    // ---------- Token / auth ----------

    public static string HashToken(string token) =>
        Convert.ToHexString(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(token)));

    /// <summary>Lookup daemon by token mentah (dari header X-Daemon-Token). Return null kalau gak cocok.</summary>
    public async Task<Daemon?> FindByTokenAsync(string token)
    {
        if (string.IsNullOrWhiteSpace(token)) return null;
        var hash = HashToken(token.Trim());
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        return await db.Daemons.FirstOrDefaultAsync(d => d.TokenHash == hash);
    }

    // ---------- Register / CRUD ----------

    /// <summary>Bikin daemon baru + token mentah sekali ini doang (yang disimpen cuma hash-nya).</summary>
    public async Task<(Daemon daemon, string plainToken)> RegisterAsync(string name, string? agentInfo)
    {
        var token = Convert.ToHexString(RandomNumberGenerator.GetBytes(32)).ToLowerInvariant();
        var daemon = new Daemon
        {
            Name = name,
            TokenHash = HashToken(token),
            AgentInfo = agentInfo
        };
        using var scope = _scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
        db.Daemons.Add(daemon);
        await db.SaveChangesAsync();
        _logger.LogInformation("Daemon registered: {Name} ({Id})", name, daemon.Id);
        return (daemon, token);
    }

    // ---------- Heartbeat ----------

    public async Task<DaemonCommand[]> HeartbeatAsync(Guid daemonId, string? agentInfo, TimeSpan wait)
    {
        // 1. Update LastSeenAt di DB (biar status Online kehitung walau gak ada komando)
        using (var scope = _scopeFactory.CreateScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
            var daemon = await db.Daemons.FindAsync(daemonId);
            if (daemon is null) return Array.Empty<DaemonCommand>();
            daemon.LastSeenAt = DateTime.UtcNow;
            if (!string.IsNullOrEmpty(agentInfo)) daemon.AgentInfo = agentInfo;
            await db.SaveChangesAsync();
        }

        // 2. Long-poll: nunggu komando masuk, maksimal 'wait' detik.
        //    Long-poll bikin latensi komando rendah tanpa websocket, dan sekalian jadi heartbeat.
        var queue = _queues.GetOrAdd(daemonId, _ => Channel.CreateUnbounded<DaemonCommand>(
            new UnboundedChannelOptions { SingleReader = true, SingleWriter = true }));

        using var cts = new CancellationTokenSource(wait);
        try
        {
            return new[] { await queue.Reader.ReadAsync(cts.Token) };
        }
        catch (OperationCanceledException)
        {
            return Array.Empty<DaemonCommand>(); // timeout long-poll = gak ada komando, coba lagi
        }
    }

    /// <summary>Antriin komando buat daemon tertentu. Return false kalau daemon-nya gak pernah ke-register / udah kehapus.</summary>
    public bool EnqueueCommand(Guid daemonId, DaemonCommand command)
    {
        var queue = _queues.GetOrAdd(daemonId, _ => Channel.CreateUnbounded<DaemonCommand>(
            new UnboundedChannelOptions { SingleReader = true, SingleWriter = true }));
        return queue.Writer.TryWrite(command);
    }

    /// <summary>Apakah daemon pernah kepaket (punya antrean komando aktif). Dipakai validasi sebelum enqueue.</summary>
    public bool IsKnown(Guid daemonId) => _queues.ContainsKey(daemonId);

    public void RemoveDaemon(Guid daemonId)
    {
        if (_queues.TryRemove(daemonId, out var queue))
            queue.Writer.TryComplete();
    }

    // ---------- Status ----------

    public static bool IsOnline(Daemon d) => DateTime.UtcNow - d.LastSeenAt < OnlineWindow;
}
