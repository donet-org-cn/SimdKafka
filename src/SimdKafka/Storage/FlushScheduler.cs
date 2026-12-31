namespace SimdKafka;

internal sealed class FlushScheduler : IDisposable
{
    // A log can be queued only once. Wake a single dedicated flusher per ready partition.
    private readonly Queue<PartitionLog> _ready = new();
    private bool _stopped;
    private readonly Task[] _workers;

    internal FlushScheduler()
    {
        _workers = new Task[Math.Clamp(Environment.ProcessorCount / 2, 1, 8)];
        for (int i = 0; i < _workers.Length; i++)
            _workers[i] = Task.Factory.StartNew(Work, CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);
    }

    internal void Schedule(PartitionLog log)
    {
        lock (_ready)
        {
            ObjectDisposedException.ThrowIf(_stopped, this);
            _ready.Enqueue(log);
            Monitor.Pulse(_ready);
        }
    }

    private void Work()
    {
        var group = new List<PendingAppend>(PartitionLog.MaxFlushBatches);
        while (true)
        {
            PartitionLog log;
            lock (_ready)
            {
                while (_ready.Count == 0)
                {
                    if (_stopped) return;
                    Monitor.Wait(_ready);
                }
                log = _ready.Dequeue();
            }
            log.FlushPending(group);
        }
    }

    public void Dispose()
    {
        lock (_ready)
        {
            _stopped = true;
            Monitor.PulseAll(_ready);
        }
        Task.WaitAll(_workers);
    }
}

internal sealed class PendingAppend(Memory<byte> data, RecordBatch batch, long allocatedProducerId, bool logAppendTime)
    : TaskCompletionSource<AppendResult>(TaskCreationOptions.RunContinuationsAsynchronously)
{
    internal Memory<byte> Data { get; } = data;
    internal RecordBatch Batch { get; set; } = batch;
    internal long AllocatedProducerId { get; } = allocatedProducerId;
    internal bool LogAppendTime { get; } = logAppendTime;
    internal AppendResult Result;
    internal bool Written;
}

internal readonly record struct AppendResult(Error Error, long Offset, long LogAppendTime = -1);
