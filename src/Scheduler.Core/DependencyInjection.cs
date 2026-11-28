using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Scheduler.Core.Daemons;
using Scheduler.Core.Execution;
using Scheduler.Core.Scheduling;
using Scheduler.Core.Streaming;

namespace Scheduler.Core;

public static class DependencyInjection
{
    public static IServiceCollection AddSchedulerCore(this IServiceCollection services)
    {
        services.AddSingleton<RunRegistry>();
        services.AddSingleton<SchedulerOptions>();
        services.AddSingleton<ProcessRunner>();
        services.AddSingleton<SchedulerEngine>();
        services.AddSingleton<DaemonRegistry>();
        services.AddHostedService<RemoteRunSweeper>();
        services.AddHostedService<SchedulerHostedService>();
        return services;
    }}

/// <summary>Jembatan biar SchedulerEngine bisa di-start via IHostedService setelah app ke-build.</summary>
public class SchedulerHostedService : IHostedService
{
    private readonly SchedulerEngine _engine;
    private readonly ILogger<SchedulerHostedService> _logger;

    public SchedulerHostedService(SchedulerEngine engine, ILogger<SchedulerHostedService> logger)
    {
        _engine = engine;
        _logger = logger;
    }

    public Task StartAsync(CancellationToken cancellationToken) => _engine.StartAsync();

    public Task StopAsync(CancellationToken cancellationToken)
    {
        _engine.Dispose();
        return Task.CompletedTask;
    }
}
