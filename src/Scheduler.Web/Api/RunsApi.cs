using System.Text;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Execution;
using Scheduler.Core.Scheduling;
using Scheduler.Core.Streaming;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Api;

public static class RunsApi
{
    // ---------- Job run history ----------

    public static IResult GetRuns(Guid jobId, SchedulerDbContext db, int limit = 50)
    {
        var runs = db.JobRuns.AsNoTracking()
            .Where(r => r.JobId == jobId)
            .OrderByDescending(r => r.StartedAt)
            .Take(limit)
            .Select(r => new
            {
                r.Id, r.JobId, r.TriggerType, r.Status, r.ExitCode,
                r.ErrorMessage, r.StartedAt, r.FinishedAt, r.LogFilePath
            })
            .ToList();
        return Results.Ok(runs);
    }

    // ---------- Manual run ----------

    /// <summary>
    /// Trigger a manual run. mode=stream (default): SSE response with live output.
    /// mode=async: returns the runId immediately, watch via /api/runs/{id}/logs.
    /// Returns 409 Conflict if the same job already has an active run (cron or manual).
    /// </summary>
    public static async Task<IResult> RunManually(
        Guid id, HttpRequest request, SchedulerDbContext db, SchedulerEngine engine,
        Scheduler.Core.SchedulerOptions options)
    {
        var job = await db.Jobs.AsNoTracking().FirstOrDefaultAsync(j => j.Id == id);
        if (job is null) return Results.NotFound(new { error = "Job not found" });

        var query = request.Query;
        var mode = query.TryGetValue("mode", out var m) ? m.ToString() : "stream";

        JobRun run;
        try
        {
            run = await engine.StartRunAsync(job, TriggerType.Manual);
        }
        catch (JobRunningException ex)
        {
            return Results.Conflict(new
            {
                error = "Job is currently running — manual trigger rejected",
                ex.Active.RunId,
                triggerType = ex.Active.TriggerType,
                startedAt = ex.Active.StartedAt
            });
        }

        if (mode.Equals("async", StringComparison.OrdinalIgnoreCase))
            return Results.Accepted($"/api/runs/{run.Id}/logs", new { runId = run.Id, status = run.Status.ToString() });

        // SSE stream of live output (started event goes through the registry channel)
        return SseStream.RunOutput(run.Id, run.LogFilePath, engine.Registry, options.BasePath);
    }

    // ---------- Run detail / cancel ----------

    public static IResult GetRun(Guid runId, SchedulerDbContext db)
    {
        var run = db.JobRuns.AsNoTracking().FirstOrDefault(r => r.Id == runId);
        return run is null ? Results.NotFound() : Results.Ok(new
        {
            run.Id, run.JobId, run.TriggerType, run.Status, run.ExitCode,
            run.ErrorMessage, run.StartedAt, run.FinishedAt
        });
    }

    public static IResult CancelRun(Guid runId, SchedulerEngine engine, SchedulerDbContext db)
    {
        var run = db.JobRuns.FirstOrDefault(r => r.Id == runId);
        if (run is null) return Results.NotFound();

        if (run.Status != RunStatus.Running && run.Status != RunStatus.Pending)
            return Results.BadRequest(new { error = $"Run is not active (status: {run.Status})" });

        var ok = engine.TryCancelRun(runId);
        return ok ? Results.Ok(new { runId, cancelled = true })
                  : Results.Conflict(new { error = "Run is no longer active in this scheduler instance" });
    }

    // ---------- Logs ----------

    /// <summary>
    /// Run output. If the run is live, this is an SSE stream (until the run exits).
    /// If finished, returns the full log as plain text (with ?tail=N to limit lines).
    /// </summary>
    public static IResult GetLogs(Guid runId, SchedulerDbContext db, RunRegistry registry,
        HttpRequest request, HttpResponse response, Scheduler.Core.SchedulerOptions options, int? tail = null)
    {
        var basePath = options.BasePath;
        var run = db.JobRuns.AsNoTracking().FirstOrDefault(r => r.Id == runId);
        if (run is null) return Results.NotFound();

        var logPath = Path.Combine(basePath, run.LogFilePath);

        // Finished run => serve snapshot from file
        if (run.Status is not (RunStatus.Pending or RunStatus.Running))
        {
            if (!System.IO.File.Exists(logPath)) return Results.Text(string.Empty, "text/plain");
            var allLines = System.IO.File.ReadAllLines(logPath);
            var text = tail is > 0
                ? string.Join('\n', allLines.TakeLast(tail.Value))
                : string.Join('\n', allLines);
            return Results.Text(text, "text/plain", Encoding.UTF8);
        }

        // Live run => SSE stream combining file backlog + live channel
        return SseStream.RunOutput(runId, run.LogFilePath, registry, basePath);
    }
}

/// <summary>Shared SSE output streaming logic for a run (used by manual run & log viewer).</summary>
public static class SseStream
{
    public static IResult RunOutput(Guid runId, string logFilePath, RunRegistry registry, string basePath) =>
        Results.Stream(async stream =>
        {
            var channel = registry.Subscribe(runId);
            var writer = new StreamWriter(stream, new UTF8Encoding(false), leaveOpen: true) { AutoFlush = false };
            var logPath = Path.Combine(basePath, logFilePath);

            if (channel is null)
            {
                // No live stream (run finished or owned by another instance) => file snapshot
                var text = System.IO.File.Exists(logPath) ? System.IO.File.ReadAllText(logPath) : string.Empty;
                foreach (var line in text.Split('\n'))
                    await WriteSseAsync(writer, "log", line.TrimEnd('\r'));
                await WriteSseAsync(writer, "exited", "stream-closed");
                return;
            }

            // The channel is unbounded and created at run start, so it holds EVERY
            // event since the beginning — no backlog replay needed.
            try
            {
                await foreach (var evt in channel.ReadAllAsync().ConfigureAwait(false))
                {
                    switch (evt.Type)
                    {
                        case RunEventType.Started:
                            await WriteSseAsync(writer, "status", evt.Status ?? "Running");
                            break;
                        case RunEventType.Log:
                            await WriteSseAsync(writer, evt.IsError ? "stderr" : "stdout", evt.Line ?? string.Empty);
                            break;
                        case RunEventType.Exited:
                            await WriteSseAsync(writer, "exited", $"status={evt.Status} exitCode={evt.ExitCode}");
                            await writer.FlushAsync().ConfigureAwait(false);
                            return;
                    }
                }
            }
            catch (OperationCanceledException) { /* client disconnected */ }
        }, "text/event-stream");

    private static async Task WriteSseAsync(StreamWriter writer, string eventName, string data)
    {
        await writer.WriteAsync($"event: {eventName}\n").ConfigureAwait(false);
        foreach (var chunk in data.Split('\n'))
            await writer.WriteAsync($"data: {chunk}\n").ConfigureAwait(false);
        await writer.WriteAsync("\n").ConfigureAwait(false);
        await writer.FlushAsync().ConfigureAwait(false);
    }}
