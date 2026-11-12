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
//   --connection-string=CS  demo override "connection string" (pola config-over-argument:
//                   value ber-spasi jalan kalau field job pakai kutip, mis.
//                   --connection-string="Server=B; Database=db; ..." )
//   --fail          exit dengan code 1 di akhir
//   --exit=NN       exit dengan code custom di akhir
//   --crash         lempar exception gak ke-handle di tengah jalan

using System.Globalization;

var duration = 10;
var interval = 1;
var tag = "";
var fail = false;
var crash = false;
var exitCode = 0;
var connectionString = ""; // di job asli: override appsettings.json kalau argumennya dikirim

foreach (var arg in args)
{
    if (arg.StartsWith("--duration=")) duration = int.Parse(arg["--duration=".Length..], CultureInfo.InvariantCulture);
    else if (arg.StartsWith("--interval=")) interval = int.Parse(arg["--interval=".Length..], CultureInfo.InvariantCulture);
    else if (arg.StartsWith("--tag=")) tag = arg["--tag=".Length..];
    else if (arg.StartsWith("--connection-string=")) connectionString = arg["--connection-string=".Length..];
    else if (arg == "--fail") { fail = true; }
    else if (arg.StartsWith("--exit=")) exitCode = int.Parse(arg["--exit=".Length..], CultureInfo.InvariantCulture);
    else if (arg == "--crash") crash = true;
    else Console.WriteLine($"[args] unknown argument: '{arg}'");
}

Console.WriteLine($"=== SampleJob started at {DateTime.Now:O} (tz={TimeZoneInfo.Local.Id}) ===");
Console.WriteLine($"[args] received {args.Length} argument(s): [{string.Join(", ", args)}]");
Console.WriteLine($"[args] duration={duration}s interval={interval}s tag='{tag}' fail={fail} crash={crash}");

// Pola config-over-argument: argumen menang over config bawaan (appsettings.json).
// Di job asli, value ini lo pass ke DbContextOptionsBuilder / provider ADO lu.
Console.WriteLine(string.IsNullOrEmpty(connectionString)
    ? "[config] pake connection bawaan appsettings.json (argumen gak dikirim)"
    : $"[config] connection string DI-OVERRIDE lewat argumen -> {MaskPassword(connectionString)}");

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
