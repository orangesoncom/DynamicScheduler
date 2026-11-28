using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using DotFlow.Core.Daemons;
using DotFlow.Core.Execution;
using DotFlow.Core.Scheduling;
using DotFlow.Core.Streaming;

namespace DotFlow.Core;

public static class DependencyInjection
{
    public static IServiceCollection AddDotFlowCore(this IServiceCollection services)
    {
        services.AddSingleton<RunRegistry>();
        services.AddSingleton<DotFlowOptions>();
        services.AddSingleton<ProcessRunner>();
        services.AddSingleton<DotFlowEngine>();
        services.AddSingleton<DaemonRegistry>();
        services.AddHostedService<RemoteRunSweeper>();
        services.AddHostedService<DotFlowHostedService>();
        return services;
    }}

/// <summary>Jembatan biar DotFlowEngine bisa di-start via IHostedService setelah app ke-build.</summary>
public class DotFlowHostedService : IHostedService
{
    private readonly DotFlowEngine _engine;
    private readonly ILogger<DotFlowHostedService> _logger;

    public DotFlowHostedService(DotFlowEngine engine, ILogger<DotFlowHostedService> logger)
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
