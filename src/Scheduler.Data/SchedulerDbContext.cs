using Microsoft.EntityFrameworkCore;
using Scheduler.Data.Entities;

namespace Scheduler.Data;

public enum DatabaseProvider
{
    Sqlite,
    Postgres,
    SqlServer
}

public class SchedulerDbContext : DbContext
{
    public SchedulerDbContext(DbContextOptions<SchedulerDbContext> options) : base(options) { }

    public DbSet<Job> Jobs => Set<Job>();
    public DbSet<JobRun> JobRuns => Set<JobRun>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Job>(e =>
        {
            e.HasKey(x => x.Id);
            e.Property(x => x.Name).HasMaxLength(200).IsRequired();
            e.Property(x => x.CronExpression).HasMaxLength(100).IsRequired();
            e.Property(x => x.TimeZoneId).HasMaxLength(100).IsRequired();
            e.Property(x => x.ArtifactPath).HasMaxLength(500).IsRequired();
            e.Property(x => x.EntryFileName).HasMaxLength(300).IsRequired();
            e.HasIndex(x => x.Enabled);
        });

        modelBuilder.Entity<JobRun>(e =>
        {
            e.HasKey(x => x.Id);
            e.Property(x => x.LogFilePath).HasMaxLength(500).IsRequired();
            e.HasOne(x => x.Job)
             .WithMany(x => x.Runs)
             .HasForeignKey(x => x.JobId)
             .OnDelete(DeleteBehavior.Cascade);
            e.HasIndex(x => new { x.JobId, x.Status });
            e.HasIndex(x => x.StartedAt);
        });
    }
}
