// SampleJob — a sample console app used to test the Dynamic Scheduler.
//
// Publish & zip it, then upload to the scheduler:
//   dotnet publish samples/SampleJob -c Release -o publish/SampleJob
//   cd publish/SampleJob && zip -r ../../SampleJob.zip .
// Upload SampleJob.zip with EntryFile=SampleJob.dll, EntryType=DotnetDll.
//
// Supported arguments:
//   --duration=NN   run for NN seconds (default 10)
//   --interval=NN   heartbeat interval in seconds (default 1)
//   --tag=XYZ       arbitrary value echoed in every heartbeat
//   --fail          exit with code 1 at the end
//   --exit=NN       exit with a custom code at the end
//   --crash         throw an unhandled exception mid-run

using System.Globalization;

var duration = 10;
var interval = 1;
var tag = "";
var fail = false;
var crash = false;
var exitCode = 0;

foreach (var arg in args)
{
    if (arg.StartsWith("--duration=")) duration = int.Parse(arg["--duration=".Length..], CultureInfo.InvariantCulture);
    else if (arg.StartsWith("--interval=")) interval = int.Parse(arg["--interval=".Length..], CultureInfo.InvariantCulture);
    else if (arg.StartsWith("--tag=")) tag = arg["--tag=".Length..];
    else if (arg == "--fail") { fail = true; }
    else if (arg.StartsWith("--exit=")) exitCode = int.Parse(arg["--exit=".Length..], CultureInfo.InvariantCulture);
    else if (arg == "--crash") crash = true;
    else Console.WriteLine($"[args] unknown argument: '{arg}'");
}

Console.WriteLine($"=== SampleJob started at {DateTime.Now:O} (tz={TimeZoneInfo.Local.Id}) ===");
Console.WriteLine($"[args] received {args.Length} argument(s): [{string.Join(", ", args)}]");
Console.WriteLine($"[args] duration={duration}s interval={interval}s tag='{tag}' fail={fail} crash={crash}");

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
