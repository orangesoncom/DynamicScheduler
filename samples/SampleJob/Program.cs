// SampleJob — contoh console app buat testing Dynamic Scheduler.
//
// Publish & zip, terus upload ke scheduler:
//   dotnet publish samples/SampleJob -c Release -o publish/SampleJob
//   cd publish/SampleJob && zip -r ../../SampleJob.zip .
// Upload SampleJob.zip dengan EntryFile=SampleJob.dll, EntryType=DotnetDll.
//
// Argumen yang didukung:
//   --duration=NN   jalan selama NN detik (default 10)
//   --interval=NN   interval heartbeat dalam detik (default 1)
//   --tag=XYZ       value bebas yang di-echo di tiap heartbeat
//   --env=NAME      pilih environment (Development/Staging/Production) — menang over env var
//   --connection-string=CS  demo override "connection string" (pola config-over-argument:
//                   value ber-spasi jalan kalau field job pakai kutip, mis.
//                   --connection-string="Server=B; Database=db; ..." )
//   --fail          exit dengan code 1 di akhir
//   --exit=NN       exit dengan code custom di akhir
//   --crash         lempar exception gak ke-handle di tengah jalan
//
// Demo config layering (precedence dari tinggi ke rendah):
//   1. argumen --connection-string   (config-over-argument)
//   2. environment variable dari scheduler (field "Environment Variables" JSON per job,
//      mis. {"ConnectionStrings__Default": "..."} atau {"DOTNET_ENVIRONMENT": "Staging"})
//   3. appsettings.{ENV}.json        (file per environment, ikut ke-zip bareng artifact)
//   4. appsettings.json              (dasar, baked-in)

using System.Globalization;
using Microsoft.Extensions.Configuration;

var duration = 10;
var interval = 1;
var tag = "";
var fail = false;
var crash = false;
var exitCode = 0;
var connectionString = ""; // di job asli: override appsettings.json kalau argumennya dikirim
var envArg = (string?)null; // null kalau argumen --env gak dikirim (biar ?? chain jalan)

foreach (var arg in args)
{
    if (arg.StartsWith("--duration=")) duration = int.Parse(arg["--duration=".Length..], CultureInfo.InvariantCulture);
    else if (arg.StartsWith("--interval=")) interval = int.Parse(arg["--interval=".Length..], CultureInfo.InvariantCulture);
    else if (arg.StartsWith("--tag=")) tag = arg["--tag=".Length..];
    else if (arg.StartsWith("--env=")) envArg = string.IsNullOrWhiteSpace(arg["--env=".Length..]) ? null : arg["--env=".Length..];
    else if (arg.StartsWith("--connection-string=")) connectionString = arg["--connection-string=".Length..];
    else if (arg == "--fail") { fail = true; }
    else if (arg.StartsWith("--exit=")) exitCode = int.Parse(arg["--exit=".Length..], CultureInfo.InvariantCulture);
    else if (arg == "--crash") crash = true;
    else Console.WriteLine($"[args] argumen gak dikenal: '{arg}'");
}

Console.WriteLine($"=== SampleJob mulai di {DateTime.Now:O} (tz={TimeZoneInfo.Local.Id}) ===");
Console.WriteLine($"[args] nerima {args.Length} argumen: [{string.Join(", ", args)}]");
Console.WriteLine($"[args] duration={duration}s interval={interval}s tag='{tag}' fail={fail} crash={crash}");

// ---------- Environment detection ----------
// Console app pakai DOTNET_ENVIRONMENT (ASPNETCORE_ENVIRONMENT itu buat web host).
// Scheduler bisa set ini via field "Environment Variables" per job, mis. {"DOTNET_ENVIRONMENT": "Staging"}.
static string? EnvOrEmpty(string name)
{
    var v = Environment.GetEnvironmentVariable(name);
    return string.IsNullOrWhiteSpace(v) ? null : v; // empty string dianggep gak ada
}

var envFromArg = !string.IsNullOrEmpty(envArg);
var envSource = "default (Production)";
var environment = envArg
    ?? EnvOrEmpty("DOTNET_ENVIRONMENT")
    ?? EnvOrEmpty("SCHEDULER_ENV")
    ?? "Production";
if (envFromArg) envSource = "argumen --env";
else if (EnvOrEmpty("DOTNET_ENVIRONMENT") is not null) envSource = "env var DOTNET_ENVIRONMENT";
Console.WriteLine($"[env] environment: {environment} (sumber: {envSource})");

// ---------- Config layering ----------
// WorkingDirectory proses job udah di-set scheduler ke folder artifact,
// jadi appsettings*.json yang ke-zip bareng artifact otomatis kebaca dari sini.
var config = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false)                          // lapis dasar
    .AddJsonFile($"appsettings.{environment}.json", optional: true)            // lapis per-env
    .AddEnvironmentVariables()                                                  // override tertinggi (menang)
    .Build();

var apiKey = config["Sample:ApiKey"];
var endpoint = config["Sample:Endpoint"];
var verbose = config.GetValue<bool>("Sample:VerboseLogging");
var connFromConfig = config.GetConnectionString("Default");

Console.WriteLine($"[config] Sample:ApiKey     = {apiKey}");
Console.WriteLine($"[config] Sample:Endpoint   = {endpoint}");
Console.WriteLine($"[config] Sample:Verbose    = {verbose}");
Console.WriteLine($"[config] ConnectionStrings:Default (dari appsettings*) = {MaskPassword(connFromConfig ?? "(gak ada)")}");

// ---------- Pola config-over-argument ----------
// Argumen menang over semua config di atas. Di job asli, value ini lo pass ke
// DbContextOptionsBuilder / provider ADO lu.
Console.WriteLine(string.IsNullOrEmpty(connectionString)
    ? "[config] connection: pake dari config files (argumen gak dikirim)"
    : $"[config] connection DI-OVERRIDE lewat argumen -> {MaskPassword(connectionString)}");

// ---------- Env var yang di-inject scheduler ----------
Console.WriteLine($"[env] TZ={Environment.GetEnvironmentVariable("TZ")} | SCHEDULER_JOB_ID={Environment.GetEnvironmentVariable("SCHEDULER_JOB_ID")} | SCHEDULER_RUN_ID={Environment.GetEnvironmentVariable("SCHEDULER_RUN_ID")}");

// Mask apa pun yang keliatan kayak password biar secret gak nyangkut di log scheduler.
static string MaskPassword(string cs)
{
    var idx = cs.IndexOf("password=", StringComparison.OrdinalIgnoreCase);
    if (idx < 0) return cs;
    var end = cs.IndexOf(';', idx);
    return cs[..(idx + "password=".Length)] + "***" + (end >= 0 ? cs[end..] : "");
}

var heartbeats = 0;
var total = (int)Math.Ceiling(duration / (double)interval);

for (var i = 0; i < total; i++)
{
    await Task.Delay(TimeSpan.FromSeconds(Math.Min(interval, duration - i * interval) > 0 ? interval : 1));

    if (crash && i == total / 2)
        throw new InvalidOperationException("Simulated crash (--crash flag was set)");

    heartbeats++;
    Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] heartbeat {heartbeats}/{total} {(tag.Length > 0 ? $"tag={tag} " : "")}(pid {Environment.ProcessId})");

    if (i % 3 == 0)
        Console.Error.WriteLine($"[{DateTime.Now:HH:mm:ss}] stderr: sample diagnostic line {i}"); // exercises stderr streaming
}

Console.WriteLine($"=== SampleJob finished: {heartbeats} heartbeat(s) ===");

if (fail) Console.Error.WriteLine("[fail] --fail flag was set, exiting with code 1");
return fail || exitCode != 0 ? (fail ? 1 : exitCode) : 0;
