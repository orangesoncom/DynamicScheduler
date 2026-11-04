using Scheduler.Core.Streaming;

namespace Scheduler.Core.Scheduling;

/// <summary>Thrown when a run is attempted on a job that already has an active run (serial-per-job rule).</summary>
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
