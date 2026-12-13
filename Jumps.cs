using System;

namespace HubSkimmer
{
    /// <summary>
    /// Date windows to extract. Windows are defined in settings.conf, one
    /// <c>[jump NAME]</c> section each (see <see cref="Jump"/> and SettingsLoader).
    /// A window is a minimum seek date (<see cref="Jump.From"/>) and how long to
    /// export after the seek lands (<see cref="Jump.MaxTimeAfterSeek"/>).
    /// Change <c>From</c> in settings.conf and run again to walk the timeline.
    ///
    /// For each window, each partition is binary-searched by sequence number
    /// (see DateSeeker) to the first event at or after <see cref="Jump.From"/>.
    /// The read then keeps events until the landed clock plus the seek span.
    /// That end is exclusive, and the landed event is included.
    /// The global <c>StopAfterExported</c> setting ends the run after that many written lines.
    /// Dropped events do not count as exported lines.
    /// Leave <see cref="Jump.Until"/> unset. It is an optional absolute end, and when
    /// it is set the earlier of Until and the seek span wins.
    ///
    /// The clock is <see cref="DateSeeker.Clock"/> (broker enqueued time unless you change it).
    /// Filters do not move the window. Set those with <c>BodyContainsAny</c> in settings.conf
    /// or in Filters.cs.
    ///
    /// Partitions are ordered inside themselves only, so every partition is searched
    /// on its own. The partitions of one window are read at the same time. Each one
    /// writes its own file, then those files are joined in partition order.
    /// <see cref="Jump.MaxKept"/> and the global <c>StopAfterExported</c> stay shared
    /// across that window, so parallel reads still stop at the same line cap.
    /// Windows run in the order listed. Overlapping windows can write
    /// the same event more than once.
    ///
    /// A search step is one short read. A partition usually takes a few dozen steps
    /// (about log2 of its length), then the forward read starts.
    ///
    /// Only read tuning stays in code, below.
    /// </summary>
    internal static class Jumps
    {
        /// <summary>
        /// Write each binary-search step to the console. Set this to false for a quiet seek.
        /// </summary>
        public static bool LogSearchSteps = true;

        /// <summary>
        /// How many partitions of one window are searched and read at the same time when
        /// settings.conf doesn't say. Set <c>MaxConcurrentPartitions</c> there, globally or in a
        /// <c>[jump]</c> section, instead of editing this.
        /// The rest wait for a free slot, in partition order. Lower it if the service
        /// is slow to send events or throttles the connection.
        /// </summary>
        public static int MaxConcurrentPartitions = 5;

        /// <summary>
        /// How many events the SDK pulls from the service and holds in memory for the
        /// forward read of each partition. Null keeps the SDK default.
        /// Keep <see cref="ReadPrefetchEvents"/> at least 2 to 3 times this value.
        /// Setting this and <see cref="ReadPrefetchEvents"/> to 500 and 2000 made every
        /// partition pause 5 seconds after each 2000 events, so they are unset on purpose.
        /// </summary>
        public static int? ReadCacheEvents = null;

        /// <summary>
        /// How many events the SDK asks the service to send ahead for each partition's
        /// forward read. Null keeps the SDK default. Memory use is about this many
        /// events per partition running at once.
        /// </summary>
        public static int? ReadPrefetchEvents = null;
    }

    /// <summary>
    /// One time window, read from a <c>[jump NAME]</c> section of settings.conf.
    /// Times are absolute. Write them as ISO 8601, for example <c>2026-12-03T13:00:00Z</c>.
    /// </summary>
    internal sealed class Jump
    {
        /// <summary>Label stored on each output line and printed in the log.</summary>
        public string Name { get; set; } = "";

        /// <summary>
        /// Minimum date to seek to. Inclusive. The search lands on the first event
        /// at or after this instant. Compared with <see cref="DateSeeker.Clock"/>.
        /// Required.
        /// </summary>
        public DateTimeOffset From { get; set; }

        /// <summary>True once <see cref="From"/> was set in settings.conf.</summary>
        public bool HasFrom { get; set; }

        /// <summary>
        /// Optional absolute end. Exclusive. Leave this unset and use
        /// <see cref="MaxTimeAfterSeek"/> to end the export. When both are set,
        /// the earlier end wins. Null with no seek span reads through the newest
        /// event currently retained.
        /// </summary>
        public DateTimeOffset? Until { get; set; }

        /// <summary>
        /// Partition ids for this window only.
        /// Null uses the partitions from settings.conf / --partitions, or every partition
        /// when that list is empty. When both are set, the window reads the overlap.
        /// </summary>
        public string[]? Partitions { get; set; }

        /// <summary>
        /// Stop this window after this many events have passed <see cref="Filters.Keep"/>,
        /// across every partition. Null means no cap. Dropped events do not count.
        /// </summary>
        public int? MaxKept { get; set; }

        /// <summary>
        /// Stop this window after this many of its lines are written.
        /// Null uses only the global <c>StopAfterExported</c>.
        /// The run also stops when the global total is reached.
        /// </summary>
        public int? StopAfterExported { get; set; }

        /// <summary>
        /// Replaces the global <c>MaxTimeAfterSeek</c> for this window.
        /// Null keeps the default. Exclusive end is the landed event's clock plus this span.
        /// </summary>
        public TimeSpan? MaxTimeAfterSeek { get; set; }

        /// <summary>
        /// Replaces the global <c>MaxConcurrentPartitions</c> for this window.
        /// Null keeps the default. How many of this window's partitions are read at the same time.
        /// </summary>
        public int? MaxConcurrentPartitions { get; set; }
    }
}
