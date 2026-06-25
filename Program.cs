using System;
using System.Linq;
using System.Threading.Tasks;
using TaskFlow;

Console.WriteLine("=== TaskFlow – Background Job Scheduler ===\n");

await using var scheduler = new JobScheduler(workerCount: 4);

// ── Hook up lifecycle events ──────────────────────────────────────────────────
scheduler.OnJobCompleted += job =>
    Console.WriteLine($"  ✓ DONE     {job}  ({(job.FinishedAt - job.StartedAt)?.TotalMilliseconds:F0}ms)");

scheduler.OnJobFailed += job =>
    Console.WriteLine($"  ✗ FAILED   {job}  error='{job.Error}'");

// ── 1. Basic jobs at different priorities ─────────────────────────────────────
Console.WriteLine("── Priority Ordering ──");

scheduler.Enqueue(new Job
{
    Name     = "SendNewsletter",
    Priority = JobPriority.Low,
    Work     = async ct => { await Task.Delay(50, ct); Console.WriteLine("    → SendNewsletter executed"); }
});

scheduler.Enqueue(new Job
{
    Name     = "SyncDatabase",
    Priority = JobPriority.Normal,
    Work     = async ct => { await Task.Delay(50, ct); Console.WriteLine("    → SyncDatabase executed"); }
});

scheduler.Enqueue(new Job
{
    Name     = "ProcessPayment",
    Priority = JobPriority.Critical,
    Work     = async ct => { await Task.Delay(50, ct); Console.WriteLine("    → ProcessPayment executed"); }
});

scheduler.Enqueue(new Job
{
    Name     = "GenerateReport",
    Priority = JobPriority.High,
    Work     = async ct => { await Task.Delay(50, ct); Console.WriteLine("    → GenerateReport executed"); }
});

await Task.Delay(600);

// ── 2. Retry logic ────────────────────────────────────────────────────────────
Console.WriteLine("\n── Retry Logic (max 2 retries) ──");

int attempt = 0;
scheduler.Enqueue(new Job
{
    Name       = "FlakyApiCall",
    Priority   = JobPriority.High,
    MaxRetries = 2,
    Work       = async ct =>
    {
        await Task.Delay(30, ct);
        if (++attempt < 3) throw new Exception($"503 Service Unavailable (attempt {attempt})");
        Console.WriteLine("    → FlakyApiCall succeeded on attempt 3");
    }
});

await Task.Delay(4000); // enough for 2 retries with backoff

// ── 3. Job that always fails ──────────────────────────────────────────────────
Console.WriteLine("\n── Permanent Failure ──");

scheduler.Enqueue(new Job
{
    Name       = "BrokenJob",
    Priority   = JobPriority.Normal,
    MaxRetries = 1,
    Work       = _ => throw new InvalidOperationException("Always broken")
});

await Task.Delay(2000);

// ── 4. Cancellation ───────────────────────────────────────────────────────────
Console.WriteLine("\n── Cancellation ──");

var longJob = new Job
{
    Name     = "LongRunningExport",
    Priority = JobPriority.Normal,
    Work     = async ct =>
    {
        Console.WriteLine("    → LongRunningExport started...");
        await Task.Delay(10_000, ct); // would take 10s
        Console.WriteLine("    → LongRunningExport finished");
    }
};

scheduler.Enqueue(longJob);
await Task.Delay(300); // let it start

// Graceful shutdown cancels it
Console.WriteLine("  Shutting down scheduler (cancels running jobs)...");

// ── 5. Job Status Summary ─────────────────────────────────────────────────────
await Task.Delay(200);
Console.WriteLine("\n── All Job Statuses ──");
foreach (var job in scheduler.AllJobs.OrderBy(j => j.CreatedAt))
    Console.WriteLine($"  {job}");

Console.WriteLine("\nDone.");
