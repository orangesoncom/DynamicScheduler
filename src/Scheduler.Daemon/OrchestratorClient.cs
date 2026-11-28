using System.Net.Http.Json;

namespace Scheduler.Daemon;

/// <summary>Komando dari orchestrator (payload POST /api/daemon/heartbeat).</summary>
public record DaemonCommandDto(
    Guid CommandId,
    string Type,
    Guid RunId,
    Guid JobId,
    string? ArtifactDownloadUrl,
    string? EntryFileName,
    int EntryType,
    string? EntryOS,
    string? Arguments,
    string? EnvironmentVariables,
    string? TimeZoneId,
    int? TimeoutMinutes,
    Guid? TargetRunId);

/// <summary>
/// Client HTTP kecil ke orchestrator: heartbeat/long-poll, download artifact,
/// upload log batch, lapor hasil run. Semua request bawa X-Daemon-Token.
/// </summary>
public class OrchestratorClient
{
    private readonly HttpClient _http;

    public OrchestratorClient(string orchestratorUrl, string token)
    {
        _http = new HttpClient { BaseAddress = new Uri(orchestratorUrl.TrimEnd('/') + "/") };
        _http.DefaultRequestHeaders.Add("X-Daemon-Token", token);
        _http.Timeout = Timeout.InfiniteTimeSpan; // long-poll butuh timeout panjang; kontrol per-request
    }

    /// <summary>Heartbeat + long-poll komando (nunggu sampai orchestrator jawab / timeout 35s sisi client).</summary>
    public async Task<DaemonCommandDto[]> HeartbeatAsync(string? agentInfo, CancellationToken ct)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(35)); // sedikit lebih dari long-poll server (25s)
        var resp = await _http.PostAsJsonAsync("api/daemon/heartbeat", new { agentInfo }, cts.Token);
        resp.EnsureSuccessStatusCode();
        return await resp.Content.ReadFromJsonAsync<DaemonCommandDto[]>(cancellationToken: cts.Token) ?? [];
    }

    /// <summary>Download artifact zip job ke folder tujuan. Return path file zip-nya.</summary>
    public async Task<string> DownloadArtifactAsync(Guid jobId, string destinationPath, CancellationToken ct)
    {
        var resp = await _http.GetAsync($"api/daemon/artifact/{jobId}", HttpCompletionOption.ResponseHeadersRead, ct);
        resp.EnsureSuccessStatusCode();
        await using var src = await resp.Content.ReadAsStreamAsync(ct);
        await using var dst = File.Create(destinationPath);
        await src.CopyToAsync(dst, ct);
        return destinationPath;
    }

    public Task PostRunStartedAsync(Guid runId) =>
        PostLogsAsync(runId, new List<(string, bool)> { ("[daemon] process started on daemon host", false) });

    /// <summary>Kirim batch baris log ke orchestrator.</summary>
    public async Task PostLogsAsync(Guid runId, IReadOnlyList<(string Text, bool IsError)> lines, CancellationToken ct = default)
    {
        var body = new
        {
            runId,
            lines = lines.Select(l => new { text = l.Text, isError = l.IsError })
        };
        var resp = await _http.PostAsJsonAsync("api/daemon/logs", body, ct);
        resp.EnsureSuccessStatusCode();
    }

    /// <summary>Lapor run selesai (exit code / status).</summary>
    public async Task PostRunCompleteAsync(Guid runId, string status, int? exitCode, string? errorMessage, CancellationToken ct = default)
    {
        var body = new { runId, status, exitCode, errorMessage };
        var resp = await _http.PostAsJsonAsync("api/daemon/run-complete", body, ct);
        resp.EnsureSuccessStatusCode();
    }
}
