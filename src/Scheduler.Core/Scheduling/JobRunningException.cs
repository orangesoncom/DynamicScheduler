using Scheduler.Core.Streaming;

namespace Scheduler.Core.Scheduling;

/// <summary>Dilempar pas ada percobaan run ke job yang masih punya run aktif (aturan serial-per-job).</summary>
public class JobRunningException : Exception
{
    public Guid JobId { get; }
    public ActiveRunInfo Active { get; }

    public JobRunningException(Guid jobId, ActiveRunInfo active)
        : base($"Job {jobId} is already running (run {active.RunId}, trigger {active.TriggerType}, started {active.StartedAt:O})")
    {
        JobId = jobId;
        Active = active;
    }
}
