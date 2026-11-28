using Microsoft.EntityFrameworkCore;
using Scheduler.Core;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Web.Api;
using Scheduler.Web.Services;

var builder = WebApplication.CreateBuilder(args);

// ----- Konfigurasi database (Sqlite buat demo; Postgres/SqlServer siap buat prod) -----
var dbProvider = Scheduler.Data.SchedulerDbContextFactory.ParseProvider(
    builder.Configuration["Database:Provider"] ?? Environment.GetEnvironmentVariable("SCHEDULER_DB_PROVIDER"));
var dbConnection = builder.Configuration["Database:Connection"]
    ?? Environment.GetEnvironmentVariable("SCHEDULER_DB_CONNECTION")
    ?? Path.Combine(builder.Environment.ContentRootPath, "data", "scheduler.db");

builder.Services.AddDbContext<SchedulerDbContext>(o =>
    Scheduler.Data.DbContextConfigurator.Configure(o, dbProvider, dbConnection));

builder.Services.AddRazorPages();
builder.Services.AddSchedulerCore();

// ----- OpenAPI / Swagger -----
builder.Services.AddOpenApi(options =>
{
    options.OpenApiVersion = Microsoft.OpenApi.OpenApiSpecVersion.OpenApi3_0;
    options.AddDocumentTransformer((doc, ctx, ct) =>
    {
        doc.Info = new Microsoft.OpenApi.OpenApiInfo
        {
            Title = "Dynamic Scheduler API",
            Version = "v1",
            Description = """
                REST API for the Dynamic Scheduler: manage jobs (upload zip artifacts, cron scheduling),
                trigger manual runs, and consume run output.

                ## Conventions
                - Cron expressions are 6-field (with seconds), e.g. `*/10 * * * * *` = every 10 seconds.
                  Validate/describe them via `GET /api/cron/describe`.
                - All timestamps are returned in UTC (ISO 8601). Display times in the job's `timeZoneId`.
                - Jobs run as separate OS processes. Only ONE run per job can be active at a time —
                  a second trigger while running returns `409 Conflict`. Different jobs run in parallel.
                - Job processes receive env vars: `TZ`, `SCHEDULER_TIMEZONE`, `SCHEDULER_JOB_ID`, `SCHEDULER_RUN_ID`.
                """
        };
        return Task.CompletedTask;
    });
});

// Arahin scheduler ke content root web app buat folder data/ (artifacts, logs)
builder.Services.AddSingleton<Scheduler.Core.SchedulerOptions>(sp =>
    new Scheduler.Core.SchedulerOptions { BasePath = builder.Environment.ContentRootPath });

// Penyedia path asset buat Razor pages/services
builder.Services.AddSingleton<IAssetPaths>(sp =>
    new AssetPaths(builder.Environment.ContentRootPath));

var app = builder.Build();

// Apply migrations pas startup (jalan buat Sqlite/Postgres/SqlServer)
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
    // SQLite butuh foldernya udah ada; dia gak bikin folder yang hilang sendiri
    if (dbProvider == Scheduler.Data.DatabaseProvider.Sqlite)
        Directory.CreateDirectory(Path.GetDirectoryName(dbConnection)!);
    await db.Database.MigrateAsync();

    // Visibility awal: job JavaJar di host yang gak punya java bakal gagal pas run
    if (await db.Jobs.AsNoTracking().AnyAsync(j => j.EntryType == Scheduler.Data.Entities.EntryType.JavaJar)
        && !Scheduler.Core.Execution.ProcessRunner.IsJavaAvailable())
    {
        var logger = app.Services.GetRequiredService<ILogger<Program>>();
        logger.LogWarning("This host hosts JavaJar jobs but no java runtime was found (set JAVA_HOME or add java to PATH) — those runs will fail until java is available");
    }
}

if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
}

app.UseStaticFiles();
app.UseRouting();

// ----- Swagger UI (helper dev/integrasi; dokumen OpenAPI selalu tersedia) -----
app.MapOpenApi(); // nge-serve /openapi/v1.json
app.UseSwaggerUI(options =>
{
    options.SwaggerEndpoint("/openapi/v1.json", "Dynamic Scheduler API v1");
    options.DocumentTitle = "Dynamic Scheduler API";
});

app.MapRazorPages();

// ----- Jobs API -----
app.MapGet("/api/jobs", JobsApi.GetAll)
    .WithSummary("List all jobs")
    .WithDescription("Returns all jobs ordered by creation date (newest first), including computed `cronDescription`.")
    .WithTags("Jobs")
    .Produces(200);

app.MapGet("/api/jobs/{id:guid}", JobsApi.GetOne)
    .WithSummary("Get a job by id")
    .WithTags("Jobs")
    .Produces(200)
    .Produces(404);

app.MapGet("/api/cron/describe", JobsApi.DescribeCron)
    .WithSummary("Validate & describe a cron expression")
    .WithDescription("Returns a human-readable description, e.g. `*/15 * * * * *` → \"Every 15 seconds\". Use this to preview schedules before saving.")
    .WithTags("Cron")
    .Produces(200)
    .Produces(400);

app.MapPost("/api/jobs", JobsApi.Create)
    .WithSummary("Create a job")
    .WithDescription("""
        Multipart form upload. Fields:

        | Field | Required | Notes |
        |---|---|---|
        | `name` | ✅ | Unique display name |
        | `cron` | ✅ | 6-field cron expression (seconds included) |
        | `artifact` | ✅ | zip file — publish output of your job project |
        | `entryFile` | ➖ | Entry file inside the zip (auto-detected if omitted) |
        | `entryType` | ➖ | `DotnetDll` (default) or `NativeExecutable` |
        | `entryOS` | ➖ | `win` / `linux` / `osx` — required for NativeExecutable |
        | `timeZone` | ➖ | IANA id, default `Asia/Jakarta` |
        | `arguments` | ➖ | Command-line args string |
        | `environmentVariables` | ➖ | JSON object, e.g. `{"KEY":"value"}` |
        | `enabled` | ➖ | default `false` |
        | `timeoutMinutes` | ➖ | Kill the process after N minutes |
        | `allowConcurrent` | ➖ | (reserved) |

        **Entry types:** `DotnetDll` runs `dotnet <file>.dll` (cross-platform);
        `JavaJar` runs `java -jar <file>.jar` (cross-platform, needs `JAVA_HOME` or `java` on PATH);
        `NativeExecutable` executes the binary directly (must match host OS).
        """)
    .WithTags("Jobs")
    .Accepts<IFormCollection>("multipart/form-data")
    .Produces(201)
    .Produces(400);

app.MapPut("/api/jobs/{id:guid}", JobsApi.Update)
    .WithSummary("Update a job (partial)")
    .WithDescription("""
        Same multipart form as create; only provided fields are applied.
        Optionally re-upload `artifact` (zip) to replace the binary.
        Changes take effect immediately: the cron schedule is rescheduled.
        """)
    .WithTags("Jobs")
    .Accepts<IFormCollection>("multipart/form-data")
    .Produces(200)
    .Produces(400)
    .Produces(404);

app.MapDelete("/api/jobs/{id:guid}", JobsApi.Delete)
    .WithSummary("Delete a job")
    .WithDescription("Removes the job, its run history, and the extracted artifact. Any in-flight run is cancelled (process killed).")
    .WithTags("Jobs")
    .Produces(204)
    .Produces(404);

app.MapPost("/api/jobs/{id:guid}/enable", (Guid id, SchedulerDbContext db, SchedulerEngine e) => JobsApi.SetEnabled(id, true, db, e))
    .WithSummary("Enable a job")
    .WithDescription("Activates the cron schedule. Next occurrence is computed immediately.")
    .WithTags("Jobs")
    .Produces(200)
    .Produces(404);

app.MapPost("/api/jobs/{id:guid}/disable", (Guid id, SchedulerDbContext db, SchedulerEngine e) => JobsApi.SetEnabled(id, false, db, e))
    .WithSummary("Disable a job")
    .WithDescription("Deactivates the cron schedule and cancels any in-flight run (process killed).")
    .WithTags("Jobs")
    .Produces(200)
    .Produces(404);

app.MapGet("/api/jobs/{id:guid}/next-occurrences", JobsApi.NextOccurrences)
    .WithSummary("Preview next scheduled occurrences")
    .WithDescription("Returns the next N occurrences in UTC, computed in the job's time zone.")
    .WithTags("Jobs")
    .Produces(200)
    .Produces(404);

// ----- Run manual / Runs API -----
app.MapPost("/api/jobs/{id:guid}/run", RunsApi.RunManually)
    .WithSummary("Trigger a manual run")
    .WithDescription("""
        Two modes via `?mode=`:

        - `stream` (default) — responds with a **Server-Sent Events** stream.
          Events: `status` (run state), `stdout` / `stderr` (output lines),
          `exited` (final: `status=<...> exitCode=<n>`). Stream closes when the process exits.
        - `async` — returns `202 Accepted` with `{ runId }` immediately.
          Poll or stream the output via `GET /api/runs/{runId}/logs`.

        **Overlap guard:** if this job already has an active run (cron or manual),
        returns `409 Conflict` with the active run's id.
        """)
    .WithTags("Runs")
    .Produces(202)
    .Produces(409)
    .Produces(404);

app.MapGet("/api/runs/{runId:guid}", RunsApi.GetRun)
    .WithSummary("Get run details")
    .WithDescription("Status is one of: `Pending`, `Running`, `Success`, `Failed`, `Timeout`, `Cancelled`.")
    .WithTags("Runs")
    .Produces(200)
    .Produces(404);

app.MapPost("/api/runs/{runId:guid}/cancel", RunsApi.CancelRun)
    .WithSummary("Cancel an active run")
    .WithDescription("Kills the process tree. Only works while the run is `Pending` or `Running`.")
    .WithTags("Runs")
    .Produces(200)
    .Produces(400)
    .Produces(404);

app.MapGet("/api/runs/{runId:guid}/logs", RunsApi.GetLogs)
    .WithSummary("Get run output (snapshot or live SSE)")
    .WithDescription("""
        Dual behavior:
        - Run **finished** → full log as `text/plain` (use `?tail=N` for last N lines).
        - Run **live** → SSE stream, same event protocol as the manual run stream.
        """)
    .WithTags("Runs")
    .Produces(200)
    .Produces(404);

app.MapGet("/api/jobs/{jobId:guid}/runs", RunsApi.GetRuns)
    .WithSummary("List run history for a job")
    .WithDescription("Most recent first. Use `?limit=N` (default 50).")
    .WithTags("Runs")
    .Produces(200)
    .Produces(404);

// ----- Daemons API (remote execution) -----
app.MapPost("/api/daemons", DaemonsApi.Register)
    .WithSummary("Register a daemon (worker)")
    .WithDescription("""
        Registers a new daemon and returns its **token** — shown only once (only the SHA-256
        hash is stored). Start the daemon on the worker server with:

        `dotnet Scheduler.Daemon.dll --orchestrator=http://this-server:5099 --token=<token> --name=<name>`

        Name must be unique (e.g. `server-b`).
        """)
    .WithTags("Daemons")
    .Produces(201)
    .Produces(400)
    .Produces(409);

app.MapGet("/api/daemons", DaemonsApi.GetAll)
    .WithSummary("List registered daemons")
    .WithDescription("Includes computed `online` status (heartbeat within the last 30s) and how many jobs target each daemon.")
    .WithTags("Daemons")
    .Produces(200);

app.MapDelete("/api/daemons/{id:guid}", DaemonsApi.Delete)
    .WithSummary("Delete a daemon (revoke its token)")
    .WithDescription("Jobs targeting this daemon fall back to local execution.")
    .WithTags("Daemons")
    .Produces(204)
    .Produces(404);

// ----- Daemon endpoints (dipanggil oleh daemon; wajib header X-Daemon-Token) -----
app.MapPost("/api/daemon/heartbeat", DaemonsApi.Heartbeat)
    .WithSummary("[daemon] Heartbeat + long-poll commands")
    .WithDescription("""
        Called by the daemon in a loop. Long-polls up to 25s waiting for a command
        (`run` or `cancel`); returns an empty array on timeout. Doubles as liveness signal —
        `LastSeenAt` is updated on every call.
        """)
    .WithTags("Daemon")
    .Produces(200)
    .Produces(401);

app.MapGet("/api/daemon/artifact/{jobId:guid}", DaemonsApi.DownloadArtifact)
    .WithSummary("[daemon] Download job artifact zip")
    .WithTags("Daemon")
    .Produces(200)
    .Produces(401)
    .Produces(404);

app.MapPost("/api/daemon/logs", DaemonsApi.UploadLogs)
    .WithSummary("[daemon] Upload a batch of log lines")
    .WithDescription("Body: `{ \"runId\": \"...\", \"lines\": [{\"text\":\"...\",\"isError\":false}] }` — lines are appended to the run's log file and relayed to SSE subscribers.")
    .WithTags("Daemon")
    .Produces(200)
    .Produces(401)
    .Produces(404);

app.MapPost("/api/daemon/run-complete", DaemonsApi.RunComplete)
    .WithSummary("[daemon] Report run finished (exit code)")
    .WithDescription("Body: `{ \"runId\":\"...\", \"status\":\"success|failed|cancelled|timeout\", \"exitCode\":0, \"errorMessage\":\"...\" }`")
    .WithTags("Daemon")
    .Produces(200)
    .Produces(401)
    .Produces(404);

app.Run();
