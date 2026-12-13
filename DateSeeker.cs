using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;

namespace HubSkimmer
{
    /// <summary>
    /// Binary search over one partition's sequence numbers.
    /// Sequence numbers increase inside a partition. <see cref="Clock"/> has to
    /// increase with them, or the search lands in the wrong place.
    /// Broker enqueued time does. A timestamp inside the payload does too only
    /// when producers enqueue those events in timestamp order on that partition.
    /// </summary>
    internal static class DateSeeker
    {
        /// <summary>Shown at startup. Keep this next to <see cref="Clock"/>.</summary>
        internal const string ClockName = "broker enqueued time";

        /// <summary>
        /// How long one search step waits when a sequence has no event.
        /// A hit returns as soon as the event arrives. Sequence numbers on a
        /// partition are contiguous, so steps normally do not sit on this timeout.
        /// </summary>
        internal static readonly TimeSpan ProbeWait = TimeSpan.FromSeconds(3);

        private const int MaxSteps = 256;

        /// <summary>
        /// The instant the binary search compares. Edit this to seek on a
        /// different value. It must be ordered by sequence number inside each partition.
        /// </summary>
        internal static DateTimeOffset Clock(EventData data)
        {
            return data.EnqueuedTime;
        }

        internal static Task<SeekResult> SeekAsync(
            EventHubConsumerClient client,
            string partitionId,
            long firstSequence,
            long lastSequence,
            DateTimeOffset target,
            CancellationToken cancellationToken,
            Action<int, long, Probe>? onStep)
        {
            var cache = new Dictionary<long, Probe>();
            return FindAsync(
                firstSequence,
                lastSequence,
                target,
                (sequence, token) => ReadProbeAsync(client, partitionId, sequence, cache, token),
                cancellationToken,
                onStep);
        }

        internal static void SelfCheck()
        {
            Check("dense -1", 0, 100, -1, Dense, 0);
            Check("dense 0", 0, 100, 0, Dense, 0);
            Check("dense 1", 0, 100, 1, Dense, 1);
            Check("dense 40", 0, 100, 40, Dense, 40);
            Check("dense 100", 0, 100, 100, Dense, 100);
            Check("dense 101", 0, 100, 101, Dense, null);

            Check("sparse -5", 0, 30, -5, Sparse, 0);
            Check("sparse 0", 0, 30, 0, Sparse, 0);
            Check("sparse 5", 0, 30, 5, Sparse, 10);
            Check("sparse 10", 0, 30, 10, Sparse, 10);
            Check("sparse 20", 0, 30, 20, Sparse, 20);
            Check("sparse 25", 0, 30, 25, Sparse, 30);
            Check("sparse 30", 0, 30, 30, Sparse, 30);
            Check("sparse 31", 0, 30, 31, Sparse, null);

            Check("retention 40", 50, 100, 40, Retention, 50);
            Check("retention 75", 50, 100, 75, Retention, 75);
            Check("retention 101", 50, 100, 101, Retention, null);

            Check("dups 5", 0, 10, 5, Duplicates, 4);
            Check("dups 6", 0, 10, 6, Duplicates, 7);
            Check("dups 7", 0, 10, 7, Duplicates, 7);
        }

        private static async Task<SeekResult> FindAsync(
            long firstSequence,
            long lastSequence,
            DateTimeOffset target,
            Func<long, CancellationToken, Task<Probe>> probeAtOrAfter,
            CancellationToken cancellationToken,
            Action<int, long, Probe>? onStep)
        {
            int steps = 0;

            async Task<Probe> Fetch(long sequence)
            {
                steps++;
                if (steps > MaxSteps)
                {
                    throw new InvalidOperationException(
                        "Binary search did not finish within " + MaxSteps + " steps. " +
                        "DateSeeker.Clock has to be ordered within each partition.");
                }

                Probe probe = await probeAtOrAfter(sequence, cancellationToken).ConfigureAwait(false);
                if (probe.Exists && probe.Sequence < sequence)
                {
                    throw new InvalidOperationException(
                        "Event Hub returned sequence " + probe.Sequence + " for a read starting at " + sequence + ".");
                }

                if (onStep != null)
                    onStep(steps, sequence, probe);

                return probe;
            }

            if (lastSequence < firstSequence)
                return SeekResult.Miss(steps, "empty");

            Probe first = await Fetch(firstSequence).ConfigureAwait(false);
            if (!first.Exists)
                return SeekResult.Miss(steps, "no event at the start of the partition");

            if (first.Time >= target)
                return SeekResult.Hit(first.Sequence, first.Time, steps);

            if (first.Sequence >= lastSequence)
                return SeekResult.Miss(steps, "newest event is before the window");

            Probe last = await Fetch(lastSequence).ConfigureAwait(false);
            if (!last.Exists || last.Time < target)
                return SeekResult.Miss(steps, "newest event is before the window");

            long low = first.Sequence + 1;
            long high = last.Sequence;
            long best = last.Sequence;
            DateTimeOffset bestTime = last.Time;
            long previousLow = long.MinValue;
            long previousHigh = long.MaxValue;

            while (low <= high)
            {
                if (low == previousLow && high == previousHigh)
                {
                    throw new InvalidOperationException(
                        "Binary search stopped making progress. DateSeeker.Clock may be unsorted.");
                }

                previousLow = low;
                previousHigh = high;

                long mid = low + ((high - low) / 2);
                Probe probe = await Fetch(mid).ConfigureAwait(false);
                if (!probe.Exists || probe.Sequence > high)
                {
                    high = mid - 1;
                    continue;
                }

                if (probe.Time < target)
                {
                    low = probe.Sequence + 1;
                }
                else
                {
                    best = probe.Sequence;
                    bestTime = probe.Time;
                    high = probe.Sequence > mid ? mid - 1 : probe.Sequence - 1;
                }
            }

            return SeekResult.Hit(best, bestTime, steps);
        }

        private static async Task<Probe> ReadProbeAsync(
            EventHubConsumerClient client,
            string partitionId,
            long sequence,
            Dictionary<long, Probe> cache,
            CancellationToken cancellationToken)
        {
            if (cache.TryGetValue(sequence, out Probe cached))
                return cached;

            var options = new ReadEventOptions
            {
                MaximumWaitTime = ProbeWait,
                CacheEventCount = 1,
                PrefetchCount = 4,
            };

            EventPosition position = EventPosition.FromSequenceNumber(sequence, isInclusive: true);
            await using var enumerator = client
                .ReadEventsFromPartitionAsync(partitionId, position, options, cancellationToken)
                .GetAsyncEnumerator(cancellationToken);

            Probe probe = Probe.Miss();
            if (await enumerator.MoveNextAsync().ConfigureAwait(false))
            {
                EventData data = enumerator.Current.Data;
                if (data != null)
                    probe = Probe.Hit(data.SequenceNumber, Clock(data));
            }

            cache[sequence] = probe;
            if (probe.Exists)
                cache[probe.Sequence] = probe;

            return probe;
        }

        private static void Check(
            string label,
            long first,
            long last,
            int targetMinutes,
            Func<long, Probe> probe,
            long? expected)
        {
            SeekResult result = FindAsync(
                first,
                last,
                Time(targetMinutes),
                (sequence, _) => Task.FromResult(probe(sequence)),
                CancellationToken.None,
                null).GetAwaiter().GetResult();

            if (result.Sequence != expected)
            {
                string got = result.Sequence.HasValue ? result.Sequence.Value.ToString() : "none";
                string want = expected.HasValue ? expected.Value.ToString() : "none";
                throw new InvalidOperationException(
                    "Date seek self-check failed (" + label + "). Expected " + want + ", got " + got + ".");
            }
        }

        private static Probe Dense(long sequence)
        {
            if (sequence < 0 || sequence > 100)
                return Probe.Miss();

            return Probe.Hit(sequence, Time(sequence));
        }

        private static Probe Sparse(long sequence)
        {
            long[] sequences = { 0, 10, 20, 30 };
            foreach (long existing in sequences)
            {
                if (existing >= sequence)
                    return Probe.Hit(existing, Time(existing));
            }

            return Probe.Miss();
        }

        private static Probe Retention(long sequence)
        {
            const long min = 50;
            const long max = 100;
            if (sequence < min)
                return Probe.Hit(min, Time(min));
            if (sequence > max)
                return Probe.Miss();

            return Probe.Hit(sequence, Time(sequence));
        }

        private static Probe Duplicates(long sequence)
        {
            if (sequence < 0 || sequence > 10)
                return Probe.Miss();

            long minutes = sequence;
            if (sequence >= 4 && sequence <= 6)
                minutes = 5;

            return Probe.Hit(sequence, Time(minutes));
        }

        private static DateTimeOffset Time(long minutes)
        {
            return new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).AddMinutes(minutes);
        }

        internal readonly struct Probe
        {
            private Probe(bool exists, long sequence, DateTimeOffset time)
            {
                Exists = exists;
                Sequence = sequence;
                Time = time;
            }

            public bool Exists { get; }
            public long Sequence { get; }
            public DateTimeOffset Time { get; }

            public static Probe Hit(long sequence, DateTimeOffset time)
            {
                return new Probe(true, sequence, time);
            }

            public static Probe Miss()
            {
                return new Probe(false, 0, default);
            }
        }

        internal readonly struct SeekResult
        {
            private SeekResult(long? sequence, DateTimeOffset? time, int steps, string reason)
            {
                Sequence = sequence;
                Time = time;
                Steps = steps;
                Reason = reason;
            }

            public long? Sequence { get; }
            public DateTimeOffset? Time { get; }
            public int Steps { get; }
            public string Reason { get; }

            public static SeekResult Hit(long sequence, DateTimeOffset time, int steps)
            {
                return new SeekResult(sequence, time, steps, "found");
            }

            public static SeekResult Miss(int steps, string reason)
            {
                return new SeekResult(null, null, steps, reason);
            }
        }
    }
}
