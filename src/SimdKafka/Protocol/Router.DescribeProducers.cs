namespace SimdKafka;

internal sealed partial class Router
{
    internal static void DescribeProducers<T>(ref WireReader r, WireWriter w, Request request,
        Func<string, T?> find, Func<T?, int, (Error Error, ProducerDescription[] Producers)> describe) where T : class
    {
        int count = r.ArrayLength(true);
        w.I32(0);
        w.ArrayLength(count, true);
        for (int i = 0; i < count; i++)
        {
            string topicName = r.Text(true);
            bool allowed = request.AllowsTopic(topicName, AclOperation.Read);
            var topic = allowed ? find(topicName) : null;
            int partitions = r.ArrayLength(true);
            w.Text(topicName, true);
            w.ArrayLength(partitions, true);
            for (int p = 0; p < partitions; p++)
            {
                int partition = r.I32();
                var (error, producers) = allowed ? describe(topic, partition) : (Error.TopicAuthorizationFailed, []);
                w.I32(partition);
                w.Write(error);
                w.Text(null, true);
                w.ArrayLength(producers.Length, true);
                foreach (var (id, epoch, sequence, stamp, coordinatorEpoch, first) in producers)
                {
                    w.I64(id);
                    w.I32(epoch);
                    w.I32(sequence);
                    w.I64(stamp);
                    w.I32(coordinatorEpoch);
                    w.I64(first);
                    w.UVar(0);
                }
                w.UVar(0);
            }
            r.Tags();
            w.UVar(0);
        }
        r.Tags();
        r.End();
        w.UVar(0);
    }
}
