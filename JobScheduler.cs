using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace TaskFlow;

/// <summary>
/// Background job scheduler.
/// - Priority-based dispatch (Critical → High → Normal → Low)
/// - Async execution with CancellationToken support
/// - Automatic retry with exponential backoff
/// - Full lifecycle tracking: Pending → Running → Completed / Failed
/// - Graceful shutdown: waits for running jobs before stopping
/// </summary>
public sealed class JobScheduler : IAsyncDisposable
{
    private readonly JobPriorityQueue                    _queue   = new();
    private readonly ConcurrentDictionary<Guid, Job>     _jobs    = new();
    private readonly SemaphoreSlim                       _signal  = new(0);
    private readonly CancellationTokenSource             _cts     = new();
    private readonly int                                 _workers;
    private readonly Task[]                              _workerTasks;

    // ── Events ────────────────────────────────────────────────────────────────
    public event Action<Job>? OnJobCompleted;
    public event Action<Job>? OnJobFailed;

    public JobScheduler(int workerCount = 4)
    {
        _workers     = workerCount;
        _workerTasks = Enumerable.Range(0, workerCount)
                                 .Select(_ => Task.Run(() => WorkerLoop(_cts.Token)))
                                 .ToArray();
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /// <summary>Enqueue a job. Returns its assigned ID.</summary>
    public Guid Enqueue(Job job)
    {
        job.Status = JobStatus.Pending;
        _jobs[job.Id] = job;
        _queue.Enqueue(job);
        _signal.Release();           // wake up a worker
        return job.Id;
    }

    /// <summary>Get current state of any job by ID.</summary>
    public Job? GetJob(Guid id) => _jobs.TryGetValue(id, out var j) ? j : null;

    /// <summary>Snapshot of all tracked jobs.</summary>
    public IReadOnlyCollection<Job> AllJobs => _jobs.Values.ToList();

    /// <summary>Graceful shutdown — waits for all running jobs to finish.</summary>
    public async ValueTask DisposeAsync()
    {
        _cts.Cancel();
        _signal.Release(_workers);   // unblock workers so they can exit
        await Task.WhenAll(_workerTasks);
        _cts.Dispose();
        _signal.Dispose();
    }

    // ── Worker loop ───────────────────────────────────────────────────────────

    private async Task WorkerLoop(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                // Wait until a job is available or we're cancelled
                await _signal.WaitAsync(ct);
            }
            catch (OperationCanceledException) { break; }

            if (!_queue.TryDequeue(out var job) || job is null) continue;

            await ExecuteWithRetry(job, ct);
        }
    }

    private async Task ExecuteWithRetry(Job job, CancellationToken ct)
    {
        while (job.Attempts <= job.MaxRetries)
        {
            // Check cancellation before each attempt
            if (ct.IsCancellationRequested)
            {
                job.Status     = JobStatus.Cancelled;
                job.FinishedAt = DateTime.UtcNow;
                return;
            }

            job.Status    = JobStatus.Running;
            job.StartedAt ??= DateTime.UtcNow;
            job.Attempts++;

            try
            {
                await job.Work(ct);

                job.Status     = JobStatus.Completed;
                job.FinishedAt = DateTime.UtcNow;
                OnJobCompleted?.Invoke(job);
                return;
            }
            catch (OperationCanceledException)
            {
                job.Status     = JobStatus.Cancelled;
                job.FinishedAt = DateTime.UtcNow;
                return;
            }
            catch (Exception ex)
            {
                job.Error = ex.Message;

                if (job.Attempts > job.MaxRetries)
                {
                    job.Status     = JobStatus.Failed;
                    job.FinishedAt = DateTime.UtcNow;
                    OnJobFailed?.Invoke(job);
                    return;
                }

                // Exponential backoff: 500ms, 1s, 2s …
                int delayMs = 500 * (int)Math.Pow(2, job.Attempts - 1);
                Console.WriteLine($"  ↻ Retry {job.Attempts}/{job.MaxRetries} for [{job.Name}] in {delayMs}ms — {ex.Message}");
                await Task.Delay(delayMs, ct);
            }
        }
    }
}
