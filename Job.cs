using System;
using System.Threading;
using System.Threading.Tasks;

namespace TaskFlow;

// ── Job Priority ──────────────────────────────────────────────────────────────
public enum JobPriority { Low = 0, Normal = 1, High = 2, Critical = 3 }

// ── Job Status (lifecycle) ────────────────────────────────────────────────────
public enum JobStatus { Pending, Running, Completed, Failed, Cancelled }

// ── Job Definition ────────────────────────────────────────────────────────────
public sealed class Job
{
    public Guid        Id          { get; }      = Guid.NewGuid();
    public string      Name        { get; init; } = "Unnamed";
    public JobPriority Priority    { get; init; } = JobPriority.Normal;
    public int         MaxRetries  { get; init; } = 3;
    public Func<CancellationToken, Task> Work { get; init; } = _ => Task.CompletedTask;

    // ── Lifecycle state (updated by scheduler) ─────────────────────────────
    public JobStatus   Status      { get; internal set; } = JobStatus.Pending;
    public int         Attempts    { get; internal set; } = 0;
    public string?     Error       { get; internal set; }
    public DateTime    CreatedAt   { get; }      = DateTime.UtcNow;
    public DateTime?   StartedAt   { get; internal set; }
    public DateTime?   FinishedAt  { get; internal set; }

    public override string ToString() =>
        $"[{Id.ToString()[..8]}] {Name} | {Priority} | {Status} | attempts={Attempts}";
}
