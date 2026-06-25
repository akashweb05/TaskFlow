# TaskFlow – Background Job Scheduler

Priority-based background job scheduler with retry, cancellation, and lifecycle tracking.

## Run

```bash
dotnet run
```

## API

```csharp
await using var scheduler = new JobScheduler(workerCount: 4);

// Enqueue a simple job
scheduler.Enqueue(new Job
{
    Name     = "SendEmail",
    Priority = JobPriority.High,
    Work     = async ct => { await SendEmailAsync(ct); }
});

// Enqueue with retry
scheduler.Enqueue(new Job
{
    Name       = "CallExternalApi",
    Priority   = JobPriority.Normal,
    MaxRetries = 3,
    Work       = async ct => { await CallApiAsync(ct); }
});

// Listen to lifecycle events
scheduler.OnJobCompleted += job => Console.WriteLine($"Done: {job.Name}");
scheduler.OnJobFailed    += job => Console.WriteLine($"Failed: {job.Name} — {job.Error}");

// Check job state
var job = scheduler.GetJob(id);
Console.WriteLine(job.Status); // Pending / Running / Completed / Failed / Cancelled

// Graceful shutdown (waits for running jobs)
await scheduler.DisposeAsync();
```

## Job Lifecycle

```
Enqueue() → Pending → Running → Completed
                    ↘ (exception) → retry → ... → Failed
                    ↘ (ct cancelled) → Cancelled
```

## Design

| Concern | Mechanism |
|---------|-----------|
| Priority ordering | `SortedSet` keyed by `(-priority, sequence)` |
| Worker dispatch | `SemaphoreSlim` as async signal — workers sleep until a job arrives |
| Retry | Exponential backoff: 500ms → 1s → 2s |
| Cancellation | `CancellationToken` passed into every job's `Work` delegate |
| Graceful shutdown | `CancellationTokenSource.Cancel()` + `Task.WhenAll(workers)` |
| State tracking | `ConcurrentDictionary<Guid, Job>` — O(1) lookup by ID |
