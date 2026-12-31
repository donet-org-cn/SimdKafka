namespace SimdKafka;

internal readonly record struct FetchPartition(int Id, int Epoch, long Offset, int Max, int Slot = -1);
internal readonly record struct FetchTopic(string? Name, Guid Id, FetchPartition[] Partitions);

internal readonly record struct FetchResponseState(Error Error, long HighWatermark, long LogStartOffset, int PreferredReplica,
    long LastStableOffset = -1);

internal sealed class FetchSession
{
    private const int MaxPartitions = 256;
    private static int _lastId;
    private int _id, _nextEpoch;
    private bool _byId;
    private readonly Dictionary<PartitionKey, Location> _locations = [];
    private FetchResponseState?[] _lastResponses = [];
    private FetchTopic[] _topics = [];

    private readonly record struct PartitionKey(string? Name, Guid TopicId, int Partition);
    private readonly record struct Location(FetchPartition[] Partitions, int Index);

    internal static (FetchTopic[] Topics, FetchTopic[] Forgotten, string Rack) ReadTopics(ReadOnlySpan<byte> body, short version)
    {
        bool compact = version >= 12, byId = version >= 13;
        var r = new WireReader(body);
        int count = r.ArrayLength(compact);
        var topics = count == 0 ? [] : new FetchTopic[count];
        for (int t = 0; t < topics.Length; t++)
        {
            Guid id = byId ? r.Uuid() : Guid.Empty;
            string? name = byId ? null : r.Text(compact);
            var partitions = new FetchPartition[r.ArrayLength(compact)];
            for (int p = 0; p < partitions.Length; p++)
            {
                int partition = r.I32();
                int epoch = version >= 9 ? r.I32() : -1;
                long offset = r.I64();
                if (compact) r.I32();
                if (version >= 5) r.I64();
                partitions[p] = new(partition, epoch, offset, r.I32());
                r.EndStruct(compact);
            }
            r.EndStruct(compact);
            topics[t] = new FetchTopic(name, id, partitions);
        }
        FetchTopic[] forgotten = [];
        if (version >= 7)
        {
            count = r.ArrayLength(compact);
            if (count > 0) forgotten = new FetchTopic[count];
            for (int i = 0; i < forgotten.Length; i++)
            {
                Guid id = byId ? r.Uuid() : Guid.Empty;
                string? name = byId ? null : r.Text(compact);
                var partitions = new FetchPartition[r.ArrayLength(compact)];
                for (int p = 0; p < partitions.Length; p++) partitions[p] = new(r.I32(), -1, 0, 0);
                forgotten[i] = new FetchTopic(name, id, partitions);
                r.EndStruct(compact);
            }
        }
        string rack = version >= 11 ? r.Text(compact) : "";
        ReadRequestTags(ref r, version);
        r.End();
        return (topics, forgotten, rack);
    }

    internal static void ReadRequestTags(ref WireReader r, short version)
    {
        if (version < 15) { r.EndStruct(version >= 12); return; }
        // From v15 the replica ID is in the optional ReplicaState tag, absent for consumers.
        uint count = r.UVar(), previous = 0;
        for (uint i = 0; i < count; i++)
        {
            uint tag = r.UVar();
            if (i != 0 && tag <= previous) throw new WireException("Unordered Fetch tags");
            previous = tag;
            var data = r.Take(checked((int)r.UVar()));
            if (tag != 1) continue;
            var replica = new WireReader(data);
            if (replica.I32() != -1) throw new WireException("Kafka replica Fetch is unsupported");
            replica.I64();
            replica.Tags();
            replica.End();
        }
    }

    internal Error Resolve(int id, int epoch, bool byId, bool valid, FetchTopic[] forgotten, ref FetchTopic[] updated,
        out int sessionId)
    {
        sessionId = 0;
        if (epoch < -1 || id < 0) return Error.InvalidFetchSessionEpoch;
        if (epoch <= 0)
        {
            Close();
            if (epoch == -1 || !valid || !Fits(updated))
                return Error.None;

            _topics = updated;
            if (!IndexTopics()) { Close(); return Error.InvalidRequest; }
            _byId = byId;
            int newId;
            do newId = Interlocked.Increment(ref _lastId) & int.MaxValue; while (newId == 0);
            sessionId = _id = newId;
            _nextEpoch = 1;
            return Error.None;
        }
        if (_id == 0 || id != _id) return Error.FetchSessionIdNotFound;
        if (epoch != _nextEpoch) return Error.InvalidFetchSessionEpoch;
        if (_byId != byId) return Error.FetchSessionTopicIdError;
        if (!valid) return Error.InvalidFetchSize;
        if (!Fits(updated) || !Fits(forgotten)) { Close(); return Error.FetchSessionIdNotFound; }

        bool rebuild = forgotten.Length != 0;
        foreach (var topic in updated)
            foreach (var partition in topic.Partitions)
                if (!_locations.ContainsKey(new(topic.Name, topic.Id, partition.Id))) rebuild = true;

        if (rebuild)
        {
            var partitions = _locations.ToDictionary(static pair => pair.Key,
                static pair => pair.Value.Partitions[pair.Value.Index]);
            foreach (var topic in forgotten)
                foreach (var partition in topic.Partitions)
                {
                    var key = new PartitionKey(topic.Name, topic.Id, partition.Id);
                    partitions.Remove(key);
                }
            foreach (var topic in updated)
                foreach (var partition in topic.Partitions)
                {
                    var key = new PartitionKey(topic.Name, topic.Id, partition.Id);
                    partitions[key] = partitions.TryGetValue(key, out var previous)
                        ? partition with { Slot = previous.Slot } : partition;
                }
            if (partitions.Count > MaxPartitions) { Close(); return Error.FetchSessionIdNotFound; }
            _topics = partitions.GroupBy(static pair => (pair.Key.Name, pair.Key.TopicId))
                .Select(static group => new FetchTopic(group.Key.Name, group.Key.TopicId,
                    group.Select(static pair => pair.Value).ToArray())).ToArray();
            IndexTopics();
        }
        else
        {
            foreach (var topic in updated)
                foreach (var partition in topic.Partitions)
                {
                    var location = _locations[new(topic.Name, topic.Id, partition.Id)];
                    ref var current = ref location.Partitions[location.Index];
                    current = partition with { Slot = current.Slot };
                }
        }
        updated = _topics;
        sessionId = _id;
        _nextEpoch = epoch == int.MaxValue ? 1 : epoch + 1;
        return Error.None;
    }

    internal bool RequiresUpdate(FetchPartition partition, FetchResponseState state) =>
        state.Error != Error.None || _lastResponses[partition.Slot] != state;

    internal bool CaughtUp(FetchPartition partition, PartitionLog log) =>
        _lastResponses[partition.Slot] is { Error: Error.None } previous &&
        partition.Offset == previous.HighWatermark && log.Unchanged(partition.Offset, previous.LogStartOffset);

    internal void RecordResponse(FetchTopic topic, int partition, FetchResponseState state)
    {
        var location = _locations[new(topic.Name, topic.Id, partition)];
        _lastResponses[location.Partitions[location.Index].Slot] = state;
    }

    // A hot partition must not permanently consume the entire byte budget of an incremental session.
    internal void RotateAfter(int topicIndex, int partition)
    {
        var topic = _topics[topicIndex];
        if (topic.Partitions.Length > 1)
        {
            int start = _locations[new(topic.Name, topic.Id, partition)].Index + 1;
            if (start < topic.Partitions.Length)
            {
                Rotate(topic.Partitions, start);
                for (int p = 0; p < topic.Partitions.Length; p++)
                    _locations[new(topic.Name, topic.Id, topic.Partitions[p].Id)] = new(topic.Partitions, p);
            }
        }
        if (topicIndex + 1 < _topics.Length) Rotate(_topics, topicIndex + 1);

        static void Rotate<T>(T[] array, int start)
        {
            array.AsSpan(0, start).Reverse();
            array.AsSpan(start).Reverse();
            array.AsSpan().Reverse();
        }
    }

    private static bool Fits(FetchTopic[] topics)
    {
        if (topics.Length > MaxPartitions) return false;
        int remaining = MaxPartitions;
        foreach (var topic in topics)
        {
            if (topic.Name is { Length: > 249 }) return false;
            remaining -= topic.Partitions.Length;
            if (remaining < 0) return false;
        }
        return true;
    }

    private bool IndexTopics()
    {
        // Slots travel with partitions as the session rotates, so idle polls need no per-partition hashes.
        int count = 0;
        foreach (var topic in _topics) count += topic.Partitions.Length;
        var responses = new FetchResponseState?[count];
        int slot = 0;
        _locations.Clear();
        foreach (var topic in _topics)
            for (int p = 0; p < topic.Partitions.Length; p++)
            {
                if (!_locations.TryAdd(new(topic.Name, topic.Id, topic.Partitions[p].Id), new(topic.Partitions, p)))
                    return false;
                ref var part = ref topic.Partitions[p];
                if (part.Slot >= 0) responses[slot] = _lastResponses[part.Slot];
                part = part with { Slot = slot++ };
            }
        _lastResponses = responses;
        return true;
    }

    internal void Close()
    {
        _id = _nextEpoch = 0;
        _locations.Clear();
        _lastResponses = [];
        _topics = [];
    }
}
