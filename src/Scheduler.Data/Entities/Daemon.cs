namespace Scheduler.Data.Entities;

/// <summary>
/// Daemon = worker yang ke-register ke orchestrator ini, bisa jalan di server lain.
/// Dia gak punya DB — stateless, cuma eksekutor. Yang nyimpen state tetap orchestrator.
/// </summary>
public class Daemon
{
    public Guid Id { get; set; } = Guid.NewGuid();

    /// <summary>Alias bebas, mis. "server-b" — dipakai di dropdown job, badge, dan log run. Unique.</summary>
    public string Name { get; set; } = string.Empty;

    // Token disimpen DALAM BENTUK HASH (SHA256 hex) — token asli cuma ditampilin sekali pas register.
    // Kalau DB bocor, token tetap aman karena hash-nya gak bisa di-reverse.
    public string TokenHash { get; set; } = string.Empty;

    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
    public DateTime LastSeenAt { get; set; } = DateTime.UtcNow;

    /// <summary>Info versi/OS daemon, diisi pas heartbeat (mis. "linux-x64 / net10.0"). Opsional.</summary>
    public string? AgentInfo { get; set; }
}
