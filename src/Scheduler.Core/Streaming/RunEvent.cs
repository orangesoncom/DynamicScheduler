namespace Scheduler.Core.Streaming;

public enum RunEventType
{
    Started,
    Log,
    Exited
}

/// <summary>An event broadcast to all subscribers of a run's output stream.</summary>
public record RunEvent(
    Guid RunId,
    RunEventType Type,
    string? Line = null,
    bool IsError = false,
    int? ExitCode = null,
    string? Status = null);

/// <summary>Info about the currently active run of a job (for overlap guard + 409 responses).</summary>
public record ActiveRunInfo(Guid RunId, string TriggerType, DateTime StartedAt);
