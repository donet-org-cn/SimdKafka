namespace SimdKafka;

internal sealed class FlushScheduler : IDisposable
{
    // A log can be queued only once. Wake a single dedicated flusher per ready partition.
    private readonly Queue<PartitionLog> _ready = new();
    private bool _stopped;
    private readonly Task[] _workers;
    // On a saturated device, concurrent syncs can spend hundreds of milliseconds
    // waiting for the same journal. Limit in-flight work briefly, then probe again.
    private const int SlowFlushMs = 64;
    private const int CooldownMs = 160;
    private int _busy;
    private long _cooldownUntil;

    internal LogCacheWindow? Cache { get; }

    internal FlushScheduler(long? cacheBytes = null)
    {
        if (OperatingSystem.IsLinux() && Environment.Is64BitProcess && cacheBytes != 0)
            Cache = new LogCacheWindow(cacheBytes ?? LogCacheWindow.DefaultBytes);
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
        var buffers = new List<ReadOnlyMemory<byte>>(PartitionLog.MaxFlushBatches);
        while (true)
        {
            PartitionLog log;
            lock (_ready)
            {
                while (true)
                {
                    if (_ready.Count == 0)
                    {
                        if (_stopped) return;
                        Monitor.Wait(_ready);
                        continue;
                    }
                    long delay = _cooldownUntil - Environment.TickCount64;
                    if (_busy < Math.Max(2, _workers.Length / 2) || delay <= 0 || _stopped) break;
                    Monitor.Wait(_ready, (int)delay);
                }
                log = _ready.Dequeue();
                _busy++;
            }
            long start = Environment.TickCount64;
            log.FlushPending(group, buffers);
            lock (_ready)
            {
                long now = Environment.TickCount64;
                if (_busy >= 2 && now - start >= SlowFlushMs) _cooldownUntil = now + CooldownMs;
                _busy--;
                if (_ready.Count != 0) Monitor.Pulse(_ready);
            }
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
