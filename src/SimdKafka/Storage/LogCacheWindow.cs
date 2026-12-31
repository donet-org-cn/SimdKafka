using Microsoft.Win32.SafeHandles;
using System.Runtime.InteropServices;

namespace SimdKafka;

// A broker-wide FIFO of newly committed, complete ranges. A hint can free clean
// cache pages, but never deletes file contents or substitutes for fdatasync.
internal sealed partial class LogCacheWindow
{
    internal const int RangeBytes = 4 * 1024 * 1024;
    internal const long MaxBytes = 1L << 40;
    private readonly (SafeFileHandle? File, long Position)[] _ranges;
    private int _next;
    private volatile bool _unavailable;

    internal LogCacheWindow(long bytes)
    {
        if (bytes is < RangeBytes or > MaxBytes) throw new ArgumentOutOfRangeException(nameof(bytes));
        _ranges = new (SafeFileHandle?, long)[(bytes + RangeBytes - 1) / RangeBytes];
    }

    internal static long DefaultBytes => Math.Clamp(GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / 32,
        64L * 1024 * 1024, 4L * 1024 * 1024 * 1024);

    internal void Committed(SafeFileHandle file, long before, long after)
    {
        if (_unavailable) return;
        long end = after / RangeBytes * RangeBytes;
        for (long pos = before / RangeBytes * RangeBytes; pos < end; pos += RangeBytes)
        {
            (SafeFileHandle? File, long Position) old;
            lock (_ranges)
            {
                old = _ranges[_next];
                _ranges[_next] = (file, pos);
                if (++_next == _ranges.Length) _next = 0;
            }

            // Retired topics close their handles independently. The marshaller pins
            // a live handle for the call, preventing a recycled descriptor from
            // targeting a different file. Never retain a partition or its index.
            if (old.File is null || old.File.IsClosed) continue;
            try
            {
                const int dontNeed = 4;
                _ = Advise(old.File, old.Position, RangeBytes, dontNeed);
            }
            catch (ObjectDisposedException) { }
            catch (EntryPointNotFoundException) { _unavailable = true; }
        }
    }

    [LibraryImport("libc", EntryPoint = "posix_fadvise")]
    private static partial int Advise(SafeFileHandle file, long offset, long count, int advice);
}
