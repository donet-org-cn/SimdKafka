using System.Buffers;
using System.Text;

namespace SimdKafka;

internal sealed partial class Router
{
    private async ValueTask<bool> ProduceAsync(Memory<byte> body, WireWriter w, Request request)
    {
        short version = request.Version;
        bool compact = version >= 9;
        var (acks, transactional, timeout, topics, cursor) = ValidateProduce(body.Span, version);
        w.ArrayLength(topics, compact);
        for (int t = 0; t < topics; t++)
        {
            var (topic, partitions, consumed, allowed) = ReadTopic(body.Span[cursor..], w, request);
            var settings = catalog.Configurations;
            bool logAppendTime = topic is not null && settings.UsesLogAppendTime(topic.Id);
            var timestampBounds = topic is null ? null : settings.ProduceTimestampBounds(topic.Id, logAppendTime);
            cursor += consumed;
            int limit = topic is null ? 0 : settings.TopicLimit(topic.Id, BrokerOptions.NodeId);
            if (partitions == 1)
            {
                var item = BeginAppend(body, ref cursor, topic, allowed, version, acks, transactional is not null,
                    timeout, limit, logAppendTime, timestampBounds);
                var result = await item.Append;
                if (result.Error == Error.None) _changes.Signal();
                WriteProducePartition(w, version, item.Index, acks, result, item.Log?.LogStartOffset ?? -1);
            }
            else if (partitions > 1)
            {
                // Independent logs can flush concurrently. Keep response order and bound the queued slices per frame.
                const int window = 16;
                var pending = ArrayPool<PartitionAppend>.Shared.Rent(Math.Min(partitions, window));
                int sent = 0, queued = 0;
                try
                {
                    for (int p = 0; p < partitions; p += window)
                    {
                        int count = Math.Min(partitions - p, window);
                        for (; queued < count; queued++)
                            pending[queued] = BeginAppend(body, ref cursor, topic, allowed, version, acks,
                                transactional is not null, timeout, limit, logAppendTime, timestampBounds);
                        while (sent < queued)
                        {
                            var item = pending[sent++];
                            var result = await item.Append;
                            if (result.Error == Error.None) _changes.Signal();
                            WriteProducePartition(w, version, item.Index, acks, result, item.Log?.LogStartOffset ?? -1);
                        }
                        queued = sent = 0;
                    }
                }
                finally
                {
                    // Even a rejected acks=0 request cannot release its TCP buffer while a writer still uses it.
                    while (sent < queued)
                        if ((await pending[sent++].Append).Error == Error.None) _changes.Signal();
                    ArrayPool<PartitionAppend>.Shared.Return(pending, clearArray: true);
                }
            }
            if (compact) cursor += ReadTags(body.Span[cursor..]);
            w.EndStruct(compact);
        }
        w.I32(request.Quota?.Charge(request.BodyOffset + body.Length) ?? 0);
        w.EndStruct(compact);
        return acks != 0;
    }

    private readonly record struct PartitionAppend(int Index, PartitionLog? Log, ValueTask<AppendResult> Append);

    private PartitionAppend BeginAppend(Memory<byte> body, ref int cursor, Topic? topic, bool allowed, short version,
        short acks, bool transactional, int timeout, int limit, bool logAppendTime, TimestampBounds? timestampBounds)
    {
        bool compact = version >= 9;
        var (index, start, length, total) = ReadProducePartition(body.Span[cursor..], compact);
        start += cursor;
        cursor += total;
        var log = GetPartition(topic, index);
        AppendResult result;
        if (acks is not (-1 or 0 or 1) || timeout < 0) result = new(Error.InvalidRequest, -1);
        else if (!allowed) result = new(Error.TopicAuthorizationFailed, -1);
        else if (transactional) result = new(Error.InvalidTxnState, -1);
        else if (log is null) result = new(topic is null && version >= 13 ? Error.UnknownTopicId : Error.UnknownTopicOrPartition, -1);
        else if (length <= 0) result = new(Error.CorruptMessage, -1);
        else if (length > limit)
            result = new(Error.MessageTooLarge, -1);
        else if (version < 7 && length >= RecordBatch.HeaderSize && (body.Span[start + 22] & 7) == 4)
            result = new(Error.UnsupportedCompressionType, -1);
        else
            return new(index, log, log.AppendAsync(body.Slice(start, length), catalog.LastProducerId, logAppendTime, timestampBounds));
        return new(index, log, ValueTask.FromResult(result));
    }

    internal static (short Acks, string? Transactional, int Timeout, int Topics, int Position)
        ValidateProduce(ReadOnlySpan<byte> body, short version)
    {
        var r = new WireReader(body);
        bool compact = version >= 9;
        var transactional = r.NullableText(compact);
        short acks = r.I16();
        int timeout = r.I32();
        int topics = r.ArrayLength(compact);
        int position = body.Length - r.Remaining;
        for (int t = 0; t < topics; t++)
        {
            if (version >= 13) r.Take(16);
            else r.StringBytes(compact);
            int partitions = r.ArrayLength(compact);
            for (int p = 0; p < partitions; p++)
            {
                ReadProducePartition(ref r, compact, out _, out _);
                r.EndStruct(compact);
            }
            r.EndStruct(compact);
        }
        r.EndStruct(compact);
        r.End();
        return (acks, transactional, timeout, topics, position);
    }

    private (Topic? Topic, int Partitions, int Consumed, bool Allowed) ReadTopic(ReadOnlySpan<byte> body, WireWriter w, Request request)
    {
        short version = request.Version;
        bool compact = version >= 9;
        var r = new WireReader(body);
        Topic? topic;
        bool allowed;
        if (version >= 13)
        {
            Guid id = r.Uuid();
            w.Uuid(id);
            topic = catalog.Get(id);
            allowed = topic is null || request.AllowsTopic(topic.Name, AclOperation.Write);
        }
        else
        {
            var name = r.StringBytes(compact);
            w.StringBytes(name, compact);
            topic = catalog.Get(name);
            allowed = request.Access is null || request.AllowsTopic(topic?.Name ?? Encoding.UTF8.GetString(name), AclOperation.Write);
        }
        int partitions = r.ArrayLength(compact);
        w.ArrayLength(partitions, compact);
        return (topic, partitions, body.Length - r.Remaining, allowed);
    }

    private static void ReadProducePartition(ref WireReader r, bool compact, out int index, out int length)
    {
        index = r.I32();
        length = compact ? checked((int)r.UVar()) - 1 : r.I32();
        if (length != -1) r.Take(length);
    }

    internal static (int Index, int Start, int Length, int Total) ReadProducePartition(ReadOnlySpan<byte> body, bool compact)
    {
        var r = new WireReader(body);
        ReadProducePartition(ref r, compact, out int index, out int length);
        int start = body.Length - r.Remaining - Math.Max(0, length);
        r.EndStruct(compact);
        return (index, start, length, body.Length - r.Remaining);
    }

    internal static int ReadTags(ReadOnlySpan<byte> body)
    {
        var r = new WireReader(body);
        r.Tags();
        return body.Length - r.Remaining;
    }

    internal static void WriteProducePartition(WireWriter w, short version, int index, short acks, AppendResult result,
        long logStart = 0)
    {
        // The receive buffer stays leased until all writes have finished, even on disconnect.
        if (acks == 0 && result.Error != Error.None) throw new WireException("Unacknowledged produce was rejected");
        bool compact = version >= 9;
        w.I32(index);
        w.Write(result.Error);
        w.I64(result.Offset);
        w.I64(result.LogAppendTime);
        if (version >= 5) w.I64(result.Error == Error.None ? logStart : -1);
        if (version >= 8)
        {
            w.ArrayLength(0, compact);
            w.Text(null, compact);
        }
        w.EndStruct(compact);
    }

    private async ValueTask<bool> FetchAsync(ReadOnlyMemory<byte> body, WireWriter w, Request request, CancellationToken stop)
    {
        short v = request.Version;
        var head = ParseFetchHeader(body.Span, v);
        var data = body[head.BodyOffset..];
        int sessionId = 0;
        FetchTopic[] topics = [];
        if (head.SessionEpoch == -1)
        {
            request.FetchSession?.Close();
        }
        else if (request.FetchSession is { } session)
        {
            (topics, var forgotten, _) = FetchSession.ReadTopics(data.Span, v);
            Error error = session.Resolve(head.SessionId, head.SessionEpoch, v >= 13, head.Valid,
                forgotten, ref topics, out sessionId);
            if (error != Error.None)
            {
                w.I32(0);
                w.Write(error);
                w.I32(0);
                w.ArrayLength(0, v >= 12);
                w.EndStruct(v >= 12);
                return true;
            }
        }

        int start = w.Length;
        long deadline = Environment.TickCount64 + head.WaitMs;
        while (true)
        {
            long remaining = deadline - Environment.TickCount64;
            bool wait = head.Valid && remaining > 0 && head.MinBytes > 0;
            Task? changed;
            if (sessionId != 0)
            {
                changed = wait ? _changes.Capture() : null;
                if (FetchFromSession(w, request, topics, sessionId, head.SessionEpoch > 0, head.MaxBytes,
                    wait ? head.MinBytes : 0)) break;
            }
            else
            {
                // Probe the index before disk I/O when a long poll requires more than one byte.
                int minimum = wait ? head.MinBytes : 0;
                var (bytes, error) = Fetch(data.Span, w, request, head.MaxBytes, head.Valid, minimum, out changed);
                if (!wait || error || bytes >= head.MinBytes)
                {
                    if (minimum > 1)
                    {
                        w.Truncate(start);
                        Fetch(data.Span, w, request, head.MaxBytes, head.Valid, 0, out _);
                    }
                    break;
                }
                w.Truncate(start);
            }
            remaining = deadline - Environment.TickCount64;
            if (remaining <= 0) continue;
            try { await changed!.WaitAsync(TimeSpan.FromMilliseconds(remaining), stop); }
            catch (TimeoutException) { } // Select once more at the deadline.
        }
        if (request.Quota is { } quota) w.PatchI32(start, quota.Charge(w.Length));
        return true;
    }

    internal static (int WaitMs, int MinBytes, int MaxBytes, int BodyOffset, bool Valid, int SessionId, int SessionEpoch, bool ReadCommitted) ParseFetchHeader(
        ReadOnlySpan<byte> body, short version)
    {
        var r = new WireReader(body);
        int replica = version < 15 ? r.I32() : -1;
        int wait = r.I32();
        int min = r.I32();
        int max = r.I32();
        sbyte isolation = r.I8();
        int session = version >= 7 ? r.I32() : 0;
        int epoch = version >= 7 ? r.I32() : -1;
        bool valid = replica == -1 && wait >= 0 && min >= 0 && max >= 0 && isolation is 0 or 1;
        return (Math.Clamp(wait, 0, 30_000), Math.Clamp(min, 0, BrokerOptions.MaxFetchBytes),
            Math.Clamp(max, 0, BrokerOptions.MaxFetchBytes), body.Length - r.Remaining, valid, session, epoch, isolation == 1);
    }

    private (int Bytes, bool Error) Fetch(ReadOnlySpan<byte> body, WireWriter w, Request request, int max, bool valid,
        int minimum, out Task? changed)
    {
        bool probe = minimum > 1;
        short v = request.Version;
        var r = new WireReader(body);
        bool compact = v >= 12;
        bool byId = v >= 13;
        w.I32(0);
        if (v >= 7)
        {
            w.Write(Error.None);
            w.I32(0);
        }
        int count = r.ArrayLength(compact);
        changed = minimum > 0 && count != 1 ? _changes.Capture() : null;
        w.ArrayLength(count, compact);
        int total = 0;
        bool errors = !valid;
        for (int t = 0; t < count; t++)
        {
            Topic? topic;
            bool allowed;
            if (byId)
            {
                var id = r.Uuid();
                w.Uuid(id);
                topic = catalog.Get(id);
                allowed = topic is null || request.AllowsTopic(topic.Name, AclOperation.Read);
            }
            else
            {
                var name = r.StringBytes(compact);
                w.StringBytes(name, compact);
                topic = catalog.Get(name);
                allowed = request.Access is null || request.AllowsTopic(topic?.Name ?? Encoding.UTF8.GetString(name), AclOperation.Read);
            }
            int partitions = r.ArrayLength(compact);
            if (minimum > 0 && count == 1 && partitions != 1) changed = _changes.Capture();
            w.ArrayLength(partitions, compact);
            for (int p = 0; p < partitions; p++)
            {
                int index = r.I32();
                int epoch = v >= 9 ? r.I32() : -1;
                long offset = r.I64();
                if (compact) r.I32(); // Last fetched epoch. There are no earlier leader epochs on this broker.
                if (v >= 5) r.I64(); // replica log start offset
                int partitionMax = r.I32();
                r.EndStruct(compact);
                var plan = SelectFetch(topic, allowed, byId, new(index, epoch, offset, partitionMax), max, total, valid);
                var state = probe ? plan.State : WriteFetch(w, v, plan);
                if (state.Error == Error.None)
                {
                    total += plan.Size;
                    if (total < minimum && count == 1 && partitions == 1)
                        changed = plan.Log!.WaitForChange(state.HighWatermark, state.LogStartOffset);
                }
                else errors = true;
            }
            r.EndStruct(compact);
            w.EndStruct(compact);
        }
        if (v >= 7)
        {
            int forgotten = r.ArrayLength(compact);
            for (int i = 0; i < forgotten; i++)
            {
                if (byId) r.Take(16);
                else r.StringBytes(compact);
                r.Take(r.ArrayLength(compact) * sizeof(int));
                r.EndStruct(compact);
            }
        }
        if (v >= 11) r.StringBytes(compact);
        FetchSession.ReadRequestTags(ref r, v);
        r.End();
        w.EndStruct(compact);
        return (total, errors);
    }

    private readonly record struct LocalFetch(int Partition, PartitionLog? Log, long Offset, long Position, int Size,
        FetchResponseState State);

    private static LocalFetch SelectFetch(Topic? topic, bool allowed, bool byId, FetchPartition part,
        int max, int total, bool valid)
    {
        var log = GetPartition(topic, part.Id);
        Error error = !valid || part.Max < 0 ? Error.InvalidFetchSize : !allowed ? Error.TopicAuthorizationFailed :
            byId && topic is null ? Error.UnknownTopicId : log is null ? Error.UnknownTopicOrPartition :
            part.Epoch > 0 ? Error.UnknownLeaderEpoch : Error.None;
        var (result, end, position, size, start) = error == Error.None ?
            log!.Select(part.Offset, Math.Min(part.Max, max - total), total == 0) : (error, -1L, 0L, 0, -1L);
        return new(part.Id, log, part.Offset, position, size, new(result, end, start, -1, end));
    }

    private static FetchResponseState WriteFetch(WireWriter w, short v, LocalFetch plan)
    {
        bool compact = v >= 12;
        var state = plan.State;
        w.I32(plan.Partition);
        int dataStart = w.Length;
        Header(state, plan.Size);
        if (plan.Size != 0)
        {
            try
            {
                if (!plan.Log!.ReadVerified(w.Reserve(plan.Size), plan.Position, plan.Offset, state.HighWatermark,
                    zstdAllowed: v >= 10))
                    state = state with { Error = Error.UnsupportedCompressionType };
            }
            catch (IOException) { state = new(Error.KafkaStorageError, -1, -1, -1); }
            catch (TopicRetiredException) { state = new(v >= 13 ? Error.UnknownTopicId : Error.UnknownTopicOrPartition, -1, -1, -1); }
            if (state.Error != Error.None)
            {
                w.Truncate(dataStart);
                Header(state, 0);
            }
        }
        w.EndStruct(compact);
        return state;

        void Header(FetchResponseState selection, int size)
        {
            w.Write(selection.Error);
            w.I64(selection.HighWatermark);
            w.I64(selection.LastStableOffset);
            if (v >= 5) w.I64(selection.LogStartOffset);
            w.ArrayLength(-1, compact);
            if (v >= 11) w.I32(-1);
            w.ArrayLength(size, compact);
        }
    }

    private bool FetchFromSession(WireWriter w, Request request, FetchTopic[] topics, int id, bool incremental,
        int budget, int minimum)
    {
        var session = request.FetchSession!;
        int capacity = 0;
        foreach (var topic in topics) capacity += topic.Partitions.Length;
        var plans = ArrayPool<LocalFetch>.Shared.Rent(capacity);
        Span<int> counts = stackalloc int[topics.Length]; // Limited by FetchSession.MaxPartitions.
        int selected = 0;
        try
        {
            int bytes = 0, topicCount = 0;
            bool error = false;
            for (int i = 0; i < topics.Length; i++)
            {
                var requested = topics[i];
                var topic = requested.Name is null ? catalog.Get(requested.Id) : catalog.Get(requested.Name);
                bool allowed = (requested.Name ?? topic?.Name) is not { } name || request.AllowsTopic(name, AclOperation.Read);
                int first = selected;
                foreach (var part in requested.Partitions)
                {
                    if (incremental && allowed && part.Epoch <= 0 && part.Max >= 0 &&
                        GetPartition(topic, part.Id) is { } log && session.CaughtUp(part, log)) continue;
                    var plan = SelectFetch(topic, allowed, requested.Name is null, part, budget, bytes, valid: true);
                    if (incremental && plan.Size == 0 && !session.RequiresUpdate(part, plan.State)) continue;
                    plans[selected++] = plan;
                    bytes += plan.Size;
                    error |= plan.State.Error != Error.None;
                }
                counts[i] = selected - first;
                if (!incremental || counts[i] > 0) topicCount++;
            }
            if (!error && capacity != 0 && bytes < minimum) return false;

            bool compact = request.Flexible;
            w.I32(0);
            w.Write(Error.None);
            w.I32(id);
            w.ArrayLength(topicCount, compact);
            int next = 0, lastTopic = -1, lastPartition = -1;
            for (int i = 0; i < topics.Length; i++)
            {
                if (incremental && counts[i] == 0) continue;
                var requested = topics[i];
                if (requested.Name is null) w.Uuid(requested.Id);
                else w.Text(requested.Name, compact);
                w.ArrayLength(counts[i], compact);
                for (int p = 0; p < counts[i]; p++)
                {
                    var plan = plans[next++];
                    var state = WriteFetch(w, request.Version, plan);
                    session.RecordResponse(requested, plan.Partition, state);
                    if (plan.Size > 0 && state.Error == Error.None)
                    {
                        lastTopic = i;
                        lastPartition = plan.Partition;
                    }
                }
                w.EndStruct(compact);
            }
            w.EndStruct(compact);
            if (lastTopic >= 0 && capacity > 1) session.RotateAfter(lastTopic, lastPartition);
            return true;
        }
        finally
        {
            plans.AsSpan(0, selected).Clear();
            ArrayPool<LocalFetch>.Shared.Return(plans);
        }
    }

    private void OffsetForLeaderEpoch(ref WireReader r, WireWriter w, Request request)
    {
        bool compact = request.Flexible;
        int requester = request.Version >= 3 ? r.I32() : -1;
        int topics = r.ArrayLength(compact);
        w.I32(0);
        w.ArrayLength(topics, compact);
        for (int t = 0; t < topics; t++)
        {
            string name = r.Text(compact);
            var topic = catalog.Get(name);
            bool allowed = request.AllowsTopic(name, AclOperation.Describe) || request.AllowsCluster(AclOperation.ClusterAction);
            w.Text(name, compact);
            int partitions = r.ArrayLength(compact);
            w.ArrayLength(partitions, compact);
            for (int p = 0; p < partitions; p++)
            {
                int partition = r.I32(), current = r.I32(), epoch = r.I32();
                r.EndStruct(compact);
                var log = GetPartition(topic, partition);
                Error error = requester is not (-1 or -2) || current < -1 || epoch < -1 ? Error.InvalidRequest :
                    !allowed ? Error.TopicAuthorizationFailed : log is null ? Error.UnknownTopicOrPartition :
                    current > 0 ? Error.UnknownLeaderEpoch : Error.None;
                long offset = -1;
                if (error == Error.None && epoch == 0)
                    (error, _, offset) = log!.OffsetFor(-1);
                w.Write(error);
                w.I32(partition);
                w.I32(offset >= 0 ? 0 : -1);
                w.I64(offset);
                w.EndStruct(compact);
            }
            r.EndStruct(compact);
            w.EndStruct(compact);
        }
        r.EndStruct(compact); r.End();
        w.EndStruct(compact);
    }

    private void ListOffsets(ref WireReader r, WireWriter w, Request request)
    {
        short v = request.Version;
        bool compact = request.Flexible;
        int timeout = v >= 10 ? ReadListOffsetsTimeout(r) : 0;
        long deadline = timeout > 0 ? Environment.TickCount64 + timeout : long.MaxValue;
        int replica = r.I32();
        sbyte isolation = v >= 2 ? r.I8() : (sbyte)0;
        if (v >= 2) w.I32(0);
        int count = r.ArrayLength(compact);
        w.ArrayLength(count, compact);
        for (int t = 0; t < count; t++)
        {
            var name = r.StringBytes(compact);
            var topic = catalog.Get(name);
            bool allowed = request.Access is null || request.AllowsTopic(topic?.Name ?? Encoding.UTF8.GetString(name), AclOperation.Describe);
            w.StringBytes(name, compact);
            int partitions = r.ArrayLength(compact);
            w.ArrayLength(partitions, compact);
            for (int p = 0; p < partitions; p++)
            {
                int index = r.I32();
                int epoch = v >= 4 ? r.I32() : -1;
                long time = r.I64();
                int maxOffsets = v == 0 ? r.I32() : 1;
                r.EndStruct(compact);
                var log = GetPartition(topic, index);
                var (error, timestamp, offset) = replica is not (-1 or -2) || isolation is not (0 or 1) || maxOffsets < 1 ||
                    !ValidListOffsetTimestamp(time, v) || timeout < 0
                    ? (Error.InvalidRequest, -1L, -1L)
                    : !allowed ? (Error.TopicAuthorizationFailed, -1L, -1L)
                    : log is null ? (Error.UnknownTopicOrPartition, -1L, -1L)
                    : epoch > 0 ? (Error.UnknownLeaderEpoch, -1L, -1L)
                    : time == -6 ? catalog.TopicTier(topic!)?.Enabled == true ? log.OffsetFor(-4) : (Error.None, -1L, -1L)
                    : LookupOffset(log, time, deadline);
                w.I32(index);
                w.Write(error);
                if (v == 0)
                {
                    w.I32(offset < 0 ? 0 : 1);
                    if (offset >= 0) w.I64(offset);
                }
                else
                {
                    w.I64(timestamp);
                    w.I64(offset);
                    if (v >= 4) w.I32(offset < 0 ? -1 : 0);
                }
                w.EndStruct(compact);
            }
            r.EndStruct(compact);
            w.EndStruct(compact);
        }
        if (v >= 10) r.I32();
        r.EndStruct(compact);
        w.EndStruct(compact);
        r.End();
    }

    private static int ReadListOffsetsTimeout(WireReader r)
    {
        r.I32(); r.I8();
        int count = r.ArrayLength(true);
        for (int i = 0; i < count; i++)
        {
            r.StringBytes(true);
            int partitions = r.ArrayLength(true);
            for (int p = 0; p < partitions; p++)
            {
                r.Take(sizeof(int) * 2 + sizeof(long));
                r.Tags();
            }
            r.Tags();
        }
        return r.I32();
    }

    internal static bool ValidListOffsetTimestamp(long timestamp, short version) => timestamp >= (version switch
    {
        >= 11 => -6,
        >= 9 => -5,
        8 => -4,
        7 => -3,
        _ => -2
    });

    private static (Error, long, long) LookupOffset(PartitionLog log, long timestamp, long deadline)
    {
        bool timed = deadline != long.MaxValue && log.ArchivedOffset > log.LogStartOffset && (timestamp >= 0 || timestamp == -3);
        if (timed && Environment.TickCount64 >= deadline) return (Error.RequestTimedOut, -1, -1);
        var result = log.OffsetFor(timestamp);
        return timed && result.Error == Error.None && Environment.TickCount64 >= deadline ?
            (Error.RequestTimedOut, -1, -1) : result;
    }
}

internal sealed class LogChanges
{
    private readonly object _gate = new();
    private TaskCompletionSource? _next;

    internal Task Capture()
    {
        lock (_gate) return (_next ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
    }

    internal void Signal()
    {
        TaskCompletionSource? wake;
        lock (_gate)
        {
            wake = _next;
            _next = null;
        }
        wake?.SetResult();
    }
}
