// Scheduler.Daemon — worker stateless buat remote execution.
//
// Install di server B (worker), tanpa DB. Dia cuma:
//   long-poll komando ke orchestrator → pull artifact → eksekusi proses lokal
//   → stream log balik → lapor exit code.
//
// Cara jalanin:
//   dotnet Scheduler.Daemon.dll --orchestrator=http://server-a:5099 --token=<token> [--name=server-b] [--workdir=./data]
//
// Token didapat dari POST /api/daemons (register) di orchestrator — ditampilin sekali doang.

using Scheduler.Daemon;

// ---------- Parse CLI args ----------
string? orchestrator = null, token = null, name = null, workdir = null;
foreach (var arg in args)
{
    if (arg.StartsWith("--orchestrator=")) orchestrator = arg["--orchestrator=".Length..];
    else if (arg.StartsWith("--token=")) token = arg["--token=".Length..];
    else if (arg.StartsWith("--name=")) name = arg["--name=".Length..];
    else if (arg.StartsWith("--workdir=")) workdir = arg["--workdir=".Length..];
    else Console.WriteLine($"[args] argumen gak dikenal: '{arg}'");
}

if (string.IsNullOrWhiteSpace(orchestrator) || string.IsNullOrWhiteSpace(token))
{
    Console.WriteLine("Pemakaian: dotnet Scheduler.Daemon.dll --orchestrator=http://server-a:5099 --token=<token> [--name=x] [--workdir=./data]");
    return 1;
}

workdir ??= Path.Combine(AppContext.BaseDirectory, "data");
Directory.CreateDirectory(workdir);

var agentInfo = $"{(OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsLinux() ? "linux" : "osx")}-{System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture} / net{Environment.Version}";

Console.WriteLine($"=== Scheduler.Daemon ===");
Console.WriteLine($"[boot] orchestrator : {orchestrator}");
Console.WriteLine($"[boot] name         : {name ?? "(gak di-set)"}");
Console.WriteLine($"[boot] workdir      : {workdir}");
Console.WriteLine($"[boot] agent        : {agentInfo}");

var client = new OrchestratorClient(orchestrator, token);
var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); }; // Ctrl+C = shutdown rapi

var loggerFactory = Microsoft.Extensions.Logging.LoggerFactory.Create(b =>
{
    b.AddSimpleConsole(o => o.MessageTemplate = "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}{Exception}");
    b.SetMinimumLevel(LogLevel.Information);
});
var executor = new CommandExecutor(client, workdir, loggerFactory);

// ---------- Main loop: long-poll komando dengan backoff ----------
// Backoff pas orchestrator gak reachable (biar gak spam), reset ke cepat pas nyambung lagi.
var delays = new[] { 1, 2, 4, 8, 15, 30 };
var backoffIndex = 0;

Console.WriteLine("[loop] mulai long-poll komando... (Ctrl+C buat stop)");
while (!cts.IsCancellationRequested)
{
    DaemonCommandDto[]? commands = null;
    try
    {
        commands = await client.HeartbeatAsync(agentInfo, cts.Token);
        backoffIndex = 0; // nyambung → reset backoff
    }
    catch (OperationCanceledException) when (cts.IsCancellationRequested)
    {
        break;
    }
    catch (Exception ex)
    {
        var delay = delays[backoffIndex];
        backoffIndex = Math.Min(backoffIndex + 1, delays.Length - 1);
        Console.WriteLine($"[loop] gak bisa nyambung ke orchestrator ({ex.Message}) — retry dalam {delay}s");
        try { await Task.Delay(TimeSpan.FromSeconds(delay), cts.Token); } catch { break; }
        continue;
    }

    // Heartbeat sukses = kita online. Proses komando yang dapet (biasanya 0 atau 1 per poll).
    foreach (var cmd in commands)
    {
        Console.WriteLine($"[loop] komando masuk: {cmd.Type} run={cmd.RunId}");
        // Fire-and-forget: jangan blokir poll berikutnya, beberapa run bisa paralel di daemon
        _ = Task.Run(() => executor.ExecuteAsync(cmd, cts.Token));
    }
}

Console.WriteLine("[loop] shutdown.");
loggerFactory.Dispose();
return 0;
