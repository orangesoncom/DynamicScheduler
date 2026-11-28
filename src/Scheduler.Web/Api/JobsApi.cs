using System.ComponentModel.DataAnnotations;
using Microsoft.EntityFrameworkCore;
using Scheduler.Core.Scheduling;
using Scheduler.Data;
using Scheduler.Data.Entities;

namespace Scheduler.Web.Api;

public static class JobsApi
{
    public static IResult GetAll(SchedulerDbContext db)
    {
        var jobs = db.Jobs.AsNoTracking()
            .OrderByDescending(j => j.CreatedAt)
            .Select(j => new
            {
                j.Id, j.Name, j.CronExpression, j.TimeZoneId,
                j.EntryFileName, j.EntryType, j.EntryOS,
                j.Arguments, j.Enabled, j.AllowConcurrent, j.TimeoutMinutes,
                j.NextRunAt, j.CreatedAt, j.UpdatedAt
            })
            .ToList()
            .Select(j => new
            {
                j.Id, j.Name, j.CronExpression, j.TimeZoneId,
                j.EntryFileName, j.EntryType, j.EntryOS,
                j.Arguments, j.Enabled, j.AllowConcurrent, j.TimeoutMinutes,
                j.NextRunAt, j.CreatedAt, j.UpdatedAt,
                cronDescription = CronDescriber.Describe(j.CronExpression)
            });
        return Results.Ok(jobs);
    }

    public static IResult GetOne(Guid id, SchedulerDbContext db)
    {
        var job = db.Jobs.AsNoTracking().FirstOrDefault(j => j.Id == id);
        if (job is null) return Results.NotFound();
        return Results.Ok(new
        {
            job.Id, job.Name, job.CronExpression, job.TimeZoneId,
            job.EntryFileName, job.EntryType, job.EntryOS,
            job.Arguments, job.Enabled, job.AllowConcurrent, job.TimeoutMinutes,
            job.NextRunAt, job.CreatedAt, job.UpdatedAt,
            cronDescription = CronDescriber.Describe(job.CronExpression)
        });
    }

    /// <summary>Jelasin cron expression dalam bahasa manusia (sekalian validasi).</summary>
    public static IResult DescribeCron(string expression)
    {
        if (string.IsNullOrWhiteSpace(expression))
            return Results.BadRequest(new { error = "expression is required" });
        if (!SchedulerEngine.IsValidCron(expression))
            return Results.BadRequest(new { error = $"Invalid cron expression: '{expression}'" });
        return Results.Ok(new
        {
            expression,
            description = CronDescriber.Describe(expression)
        });
    }

    /// <summary>Bikin job baru: multipart form berisi metadata + artifact zip.</summary>
    public static async Task<IResult> Create(
        HttpRequest request, SchedulerDbContext db, SchedulerEngine engine,
        IWebHostEnvironment env, ILogger<Program> logger)
    {
        var form = await request.ReadFormAsync();
        var (ok, error, cmd) = ParseJobForm(form, create: true);
        if (!ok) return Results.BadRequest(new { error });

        var job = cmd!;

        // Validasi cron
        if (!SchedulerEngine.IsValidCron(job.CronExpression))
            return Results.BadRequest(new { error = $"Invalid cron expression: '{job.CronExpression}'" });

        // Artifact: file zip (optional cuma kalau udah punya artifact path — buat create wajib)
        var zip = form.Files["artifact"];
        if (zip is null || zip.Length == 0)
            return Results.BadRequest(new { error = "Artifact zip file is required (form field 'artifact')." });

        try
        {
            var (artifactPath, entryFile) = await ArtifactStore.ExtractZipAsync(zip, job.Id, env, logger);
            job.ArtifactPath = artifactPath;
            var requestedEntry = form["entryFile"].ToString();
            job.EntryFileName = !string.IsNullOrWhiteSpace(requestedEntry) ? requestedEntry : (entryFile ?? job.EntryFileName);
        }
        catch (Exception ex)
        {
            return Results.BadRequest(new { error = $"Invalid artifact: {ex.Message}" });
        }

        if (string.IsNullOrEmpty(job.EntryFileName))
            return Results.BadRequest(new { error = "entryFile is required (must exist inside the zip)." });

        // Validasi entry file-nya beneran ada di folder hasil ekstraksi
        var entryFullPath = Path.Combine(env.ContentRootPath, "data", "artifacts", job.ArtifactPath, job.EntryFileName);
        if (!File.Exists(entryFullPath))
            return Results.BadRequest(new { error = $"Entry file '{job.EntryFileName}' not found in artifact." });

        if (job.EntryType == EntryType.DotnetDll && !job.EntryFileName.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
            return Results.BadRequest(new { error = "EntryType DotnetDll requires a .dll entry file." });

        if (job.EntryType == EntryType.JavaJar && !job.EntryFileName.EndsWith(".jar", StringComparison.OrdinalIgnoreCase))
            return Results.BadRequest(new { error = "EntryType JavaJar requires a .jar entry file." });

        db.Jobs.Add(job);
        await db.SaveChangesAsync();

        if (job.Enabled) engine.ScheduleJob(job.Id, "created");

        return Results.Created($"/api/jobs/{job.Id}", job);
    }

    /// <summary>Update metadata job (cron/args/enabled/dll). Opsional re-upload artifact via multipart.</summary>
    public static async Task<IResult> Update(
        Guid id, HttpRequest request, SchedulerDbContext db, SchedulerEngine engine,
        IWebHostEnvironment env, ILogger<Program> logger)
    {
        var job = db.Jobs.FirstOrDefault(j => j.Id == id);
        if (job is null) return Results.NotFound();

        var form = await request.ReadFormAsync();
        var (ok, error, cmd) = ParseJobForm(form, create: false);
        if (!ok) return Results.BadRequest(new { error });

        // Apply field yang dikirim
        if (form.ContainsKey("name") && cmd!.Name is not null) job.Name = cmd.Name;
        if (form.ContainsKey("cron") || form.ContainsKey("cronExpression"))
        {
            if (string.IsNullOrWhiteSpace(cmd!.CronExpression)) return Results.BadRequest(new { error = "cron is required" });
            job.CronExpression = cmd.CronExpression;
        }
        if ((form.ContainsKey("timeZone") || form.ContainsKey("timeZoneId")) && !string.IsNullOrWhiteSpace(cmd!.TimeZoneId)) job.TimeZoneId = cmd.TimeZoneId;
        if (form.ContainsKey("arguments") || form.ContainsKey("args")) job.Arguments = cmd!.Arguments ?? string.Empty;
        if ((form.ContainsKey("environmentVariables") || form.ContainsKey("env")) && !string.IsNullOrWhiteSpace(cmd!.EnvironmentVariables)) job.EnvironmentVariables = cmd.EnvironmentVariables;
        if (form.ContainsKey("enabled")) job.Enabled = cmd!.Enabled;
        if (form.ContainsKey("allowConcurrent")) job.AllowConcurrent = cmd!.AllowConcurrent;
        if (form.ContainsKey("timeoutMinutes")) job.TimeoutMinutes = cmd!.TimeoutMinutes;
        if (form.ContainsKey("entryType")) job.EntryType = cmd!.EntryType;
        if (form.ContainsKey("entryOS") && cmd!.EntryOS is not null) job.EntryOS = cmd.EntryOS;

        if (!string.IsNullOrWhiteSpace(job.CronExpression) && !SchedulerEngine.IsValidCron(job.CronExpression))
            return Results.BadRequest(new { error = $"Invalid cron expression: '{job.CronExpression}'" });

        // Re-upload artifact (opsional)
        var zip = form.Files["artifact"];
        if (zip is not null && zip.Length > 0)
        {
            try
            {
                var (artifactPath, entryFile) = await ArtifactStore.ExtractZipAsync(zip, job.Id, env, logger, replace: true);
                job.ArtifactPath = artifactPath;
                if (entryFile is not null) job.EntryFileName = entryFile;
            }
            catch (Exception ex)
            {
                return Results.BadRequest(new { error = $"Invalid artifact: {ex.Message}" });
            }
        }

        job.UpdatedAt = DateTime.UtcNow;
        await db.SaveChangesAsync();

        // Reschedule dinamis
        if (job.Enabled) engine.ScheduleJob(job.Id, "updated");
        else engine.UnscheduleJob(job.Id);

        return Results.Ok(job);
    }

    public static async Task<IResult> Delete(Guid id, SchedulerDbContext db, SchedulerEngine engine, IWebHostEnvironment env)
    {
        var job = db.Jobs.FirstOrDefault(j => j.Id == id);
        if (job is null) return Results.NotFound();

        engine.UnscheduleJob(id);
        // Cancel run yang lagi jalan biar prosesnya mati bareng job-nya
        engine.TryCancelActiveRun(id);
        db.Jobs.Remove(job);
        await db.SaveChangesAsync();

        var artifactDir = Path.Combine(env.ContentRootPath, "data", "artifacts", job.ArtifactPath);
        if (Directory.Exists(artifactDir))
            Directory.Delete(artifactDir, recursive: true);

        return Results.NoContent();
    }

    public static IResult SetEnabled(Guid id, bool enabled, SchedulerDbContext db, SchedulerEngine engine)
    {
        var job = db.Jobs.FirstOrDefault(j => j.Id == id);
        if (job is null) return Results.NotFound();

        job.Enabled = enabled;
        job.UpdatedAt = DateTime.UtcNow;
        db.SaveChanges();

        if (enabled)
        {
            engine.ScheduleJob(id, "enabled");
        }
        else
        {
            engine.UnscheduleJob(id);
            // Cancel run yang jalan juga — job yang di-disable gak boleh masih ngejalanin proses
            engine.TryCancelActiveRun(id);
        }

        return Results.Ok(job);
    }

    public static IResult NextOccurrences(Guid id, SchedulerDbContext db, int count = 3)
    {
        var job = db.Jobs.AsNoTracking().FirstOrDefault(j => j.Id == id);
        if (job is null) return Results.NotFound();

        try
        {
            var expr = Cronos.CronExpression.Parse(job.CronExpression, Cronos.CronFormat.IncludeSeconds);
            var tz = SchedulerEngine.ResolveTimeZone(job.TimeZoneId);
            var occurrences = new List<string>();
            var cursor = DateTime.UtcNow;
            for (var i = 0; i < count; i++)
            {
                var next = expr.GetNextOccurrence(cursor, tz);
                if (next is null) break;
                occurrences.Add(next.Value.ToString("O"));
                cursor = next.Value.AddSeconds(1);
            }
            return Results.Ok(new { jobId = id, occurrences });
        }
        catch (Cronos.CronFormatException ex)
        {
            return Results.BadRequest(new { error = ex.Message });
        }
    }

    // ---------- helpers ----------

    private static (bool Ok, string? Error, Job? Job) ParseJobForm(IFormCollection form, bool create)
    {
        string Get(string a, string b) =>
            form.ContainsKey(a) ? form[a].ToString() : form.ContainsKey(b) ? form[b].ToString() : null!;

        var job = new Job();
        if (create)
        {
            var name = form["name"].ToString();
            if (string.IsNullOrWhiteSpace(name)) return (false, "name is required", null);
            job.Name = name;
        }

        // Cron: diterima di create DAN update (nama field 'cron' atau 'cronExpression')
        if (form.ContainsKey("cron") || form.ContainsKey("cronExpression"))
        {
            var cron = Get("cron", "cronExpression");
            if (string.IsNullOrWhiteSpace(cron)) return (false, "cron is required", null);
            job.CronExpression = cron;
        }

        // Time zone: default Asia/Jakarta; validasi IANA id kalau dikirim
        if ((form.ContainsKey("timeZone") || form.ContainsKey("timeZoneId")) && !string.IsNullOrWhiteSpace(Get("timeZone", "timeZoneId")))
        {
            var tz = Get("timeZone", "timeZoneId");
            try { TimeZoneInfo.FindSystemTimeZoneById(tz); }
            catch (TimeZoneNotFoundException) { return (false, $"Unknown time zone: '{tz}'", null); }
            job.TimeZoneId = tz;
        }
        else if (create)
        {
            job.TimeZoneId = "Asia/Jakarta";
        }

        if (form.ContainsKey("arguments") || form.ContainsKey("args"))
            job.Arguments = Get("arguments", "args");

        if (form.ContainsKey("environmentVariables") || form.ContainsKey("env"))
        {
            var raw = Get("environmentVariables", "env");
            if (!string.IsNullOrWhiteSpace(raw))
            {
                try
                {
                    var dict = System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(raw);
                    if (dict is null) return (false, "environmentVariables must be a JSON object", null);
                    job.EnvironmentVariables = raw;
                }
                catch
                {
                    return (false, "environmentVariables must be valid JSON, e.g. {\"KEY\":\"value\"}", null);
                }
            }
        }

        if (form.ContainsKey("entryType"))
        {
            if (!Enum.TryParse<EntryType>(form["entryType"].ToString(), ignoreCase: true, out var entryType))
                return (false, "entryType must be 'DotnetDll', 'JavaJar', or 'NativeExecutable'", null);
            job.EntryType = entryType;
        }

        if (form.ContainsKey("entryOS"))
            job.EntryOS = form["entryOS"].ToString();

        if (form.ContainsKey("enabled"))
        {
            if (!bool.TryParse(form["enabled"].ToString(), out var enabled))
                return (false, "enabled must be true/false", null);
            job.Enabled = enabled;
        }

        if (form.ContainsKey("allowConcurrent"))
        {
            if (!bool.TryParse(form["allowConcurrent"].ToString(), out var ac))
                return (false, "allowConcurrent must be true/false", null);
            job.AllowConcurrent = ac;
        }

        if (form.ContainsKey("timeoutMinutes"))
        {
            if (!int.TryParse(form["timeoutMinutes"].ToString(), out var t))
                return (false, "timeoutMinutes must be an integer", null);
            job.TimeoutMinutes = t > 0 ? t : null;
        }

        // Target daemon: kosong/"local" = jalan lokal di orchestrator; GUID = jalan remote di daemon itu
        if (form.ContainsKey("targetDaemon") || form.ContainsKey("targetDaemonId"))
        {
            var raw = Get("targetDaemon", "targetDaemonId");
            if (string.IsNullOrWhiteSpace(raw) || raw == "local")
            {
                job.TargetDaemonId = null;
            }
            else if (Guid.TryParse(raw, out var daemonId))
            {
                job.TargetDaemonId = daemonId;
            }
            else
            {
                return (false, "targetDaemon must be a daemon id (GUID), 'local', or empty", null);
            }
        }

        return (true, null, job);
    }
}

