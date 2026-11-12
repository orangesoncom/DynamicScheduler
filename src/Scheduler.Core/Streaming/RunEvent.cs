namespace Scheduler.Core.Streaming;

public enum RunEventType
{
    Started,
    Log,
    Exited
}

/// <summary>Event yang di-broadcast ke semua subscriber stream output sebuah run.</summary>
public record RunEvent(
    Guid RunId,
    RunEventType Type,
    string? Line = null,
    bool IsError = false,
    int? ExitCode = null,
    string? Status = null);

/// <summary>Info run yang lagi aktif di sebuah job (buat overlap guard + response 409).</summary>
public record ActiveRunInfo(Guid RunId, string TriggerType, DateTime StartedAt);
