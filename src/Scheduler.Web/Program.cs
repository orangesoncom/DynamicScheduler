using Microsoft.EntityFrameworkCore;
using Scheduler.Core;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Web.Api;
using Scheduler.Web.Services;

var builder = WebApplication.CreateBuilder(args);

// ----- Database configuration (Sqlite for demo; Postgres/SqlServer ready for prod) -----
var dbProvider = Scheduler.Data.SchedulerDbContextFactory.ParseProvider(
    builder.Configuration["Database:Provider"] ?? Environment.GetEnvironmentVariable("SCHEDULER_DB_PROVIDER"));
var dbConnection = builder.Configuration["Database:Connection"]
    ?? Environment.GetEnvironmentVariable("SCHEDULER_DB_CONNECTION")
    ?? Path.Combine(builder.Environment.ContentRootPath, "data", "scheduler.db");

builder.Services.AddDbContext<SchedulerDbContext>(o =>
    Scheduler.Data.DbContextConfigurator.Configure(o, dbProvider, dbConnection));

builder.Services.AddRazorPages();
builder.Services.AddSchedulerCore();

// Point the scheduler at the web app's content root for data/ (artifacts, logs)
builder.Services.AddSingleton<Scheduler.Core.SchedulerOptions>(sp =>
    new Scheduler.Core.SchedulerOptions { BasePath = builder.Environment.ContentRootPath });

// Asset path provider for Razor pages/services
builder.Services.AddSingleton<IAssetPaths>(sp =>
    new AssetPaths(builder.Environment.ContentRootPath));

var app = builder.Build();

// Apply migrations on startup (works for Sqlite/Postgres/SqlServer)
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<SchedulerDbContext>();
    // SQLite needs its directory to exist; it does not create missing folders itself
    if (dbProvider == Scheduler.Data.DatabaseProvider.Sqlite)
        Directory.CreateDirectory(Path.GetDirectoryName(dbConnection)!);
    await db.Database.MigrateAsync();
}

if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/Error");
}

app.UseStaticFiles();
app.UseRouting();

app.MapRazorPages();

// ----- Jobs API -----
app.MapGet("/api/jobs", JobsApi.GetAll);
app.MapGet("/api/jobs/{id:guid}", JobsApi.GetOne);
app.MapGet("/api/cron/describe", (string expression) => JobsApi.DescribeCron(expression));
app.MapPost("/api/jobs", JobsApi.Create);
app.MapPut("/api/jobs/{id:guid}", JobsApi.Update);
app.MapDelete("/api/jobs/{id:guid}", JobsApi.Delete);
app.MapPost("/api/jobs/{id:guid}/enable", (Guid id, SchedulerDbContext db, SchedulerEngine e) => JobsApi.SetEnabled(id, true, db, e));
app.MapPost("/api/jobs/{id:guid}/disable", (Guid id, SchedulerDbContext db, SchedulerEngine e) => JobsApi.SetEnabled(id, false, db, e));
app.MapGet("/api/jobs/{id:guid}/next-occurrences", JobsApi.NextOccurrences);

// ----- Manual run / Runs API -----
app.MapPost("/api/jobs/{id:guid}/run", RunsApi.RunManually);
app.MapGet("/api/runs/{runId:guid}", RunsApi.GetRun);
app.MapPost("/api/runs/{runId:guid}/cancel", RunsApi.CancelRun);
app.MapGet("/api/runs/{runId:guid}/logs", RunsApi.GetLogs);
app.MapGet("/api/jobs/{jobId:guid}/runs", RunsApi.GetRuns);

app.Run();
