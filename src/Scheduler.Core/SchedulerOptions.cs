namespace Scheduler.Core;

/// <summary>Base path under which data/ (artifacts, logs, db) lives. Set by the host app at startup.</summary>
public class SchedulerOptions
{
    /// <summary>Defaults to AppContext.BaseDirectory when not configured.</summary>
    public string BasePath { get; set; } = AppContext.BaseDirectory;
}
