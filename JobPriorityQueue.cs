using System.Collections.Generic;
using System.Threading;

namespace TaskFlow;

/// <summary>
/// Thread-safe priority queue backed by a SortedSet.
/// Higher JobPriority value = dequeued first.
/// </summary>
internal sealed class JobPriorityQueue
{
    // SortedSet needs a unique key — use (Priority desc, sequence asc)
    private readonly SortedSet<(int neg, long seq, Job job)> _set = new();
    private readonly object _lock = new();
    private long _seq = 0;

    public int Count { get { lock (_lock) return _set.Count; } }

    public void Enqueue(Job job)
    {
        lock (_lock)
        {
            long s = Interlocked.Increment(ref _seq);
            // negate priority so higher priority sorts first (SortedSet is ascending)
            _set.Add((-(int)job.Priority, s, job));
        }
    }

    public bool TryDequeue(out Job? job)
    {
        lock (_lock)
        {
            if (_set.Count == 0) { job = null; return false; }
            var first = _set.Min;
            _set.Remove(first);
            job = first.job;
            return true;
        }
    }
}
