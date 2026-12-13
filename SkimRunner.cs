using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;

namespace HubSkimmer
{
    internal static class SkimRunner
    {
        public static async Task RunAsync(AppSettings settings, CancellationToken cancellationToken)
        {
            ValidateJumps(settings);
            Filters.Configure(settings.BodyContainsAny);
            PrintPlan(settings);
            if (settings.PlanOnly)
            {
                Console.Error.WriteLine("Plan only. No connection was opened.");
                return;
            }

            Console.Error.WriteLine("Connecting...");
            await using var client = new EventHubConsumerClient(
                settings.ConsumerGroup,
                settings.ConnectionString,
                settings.EventHubName);

            string[] hubPartitions = await client.GetPartitionIdsAsync(cancellationToken);
            Array.Sort(hubPartitions, ComparePartitionIds);
            Console.Error.WriteLine("Partitions on hub: " + string.Join(", ", hubPartitions));

            EnsureKnown(settings.Partitions, hubPartitions, "Settings", settings.EventHubName);
            foreach (Jump jump in settings.Plan)
            {
                if (jump.Partitions != null)
                    EnsureKnown(jump.Partitions, hubPartitions, "Jump '" + jump.Name + "'", settings.EventHubName);
            }

            long keptTotal = 0;
            long droppedTotal = 0;
            long readTotal = 0;
            bool stopRun = false;
            bool replaceOutput = true;

            // Per-partition files live in this folder until their window is merged into the output.
            string partsDir = PartsDirectory(settings.OutputPath);
            ClearPartsDirectory(partsDir);

            try
            {
                foreach (Jump jump in settings.Plan)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (ExportFull(settings.StopAfterExported, keptTotal))
                    {
                        stopRun = true;
                        break;
                    }

                    string[] partitions = SelectPartitions(jump, settings, hubPartitions);
                    if (partitions.Length == 0)
                    {
                        Log("[" + jump.Name + "] no partitions to read.");
                        continue;
                    }

                    long room = ExportRoom(settings, jump, keptTotal, 0);
                    if (room == 0)
                    {
                        stopRun = true;
                        break;
                    }

                    int slots = Math.Min(partitions.Length, ConcurrentPartitions(settings, jump));
                    Log("[" + jump.Name + "] reading " + partitions.Length + " partitions, " + slots + " at a time.");
                    var budget = new ExportBudget(room);
                    var partPaths = new string[partitions.Length];
                    var tasks = new Task<Totals>[partitions.Length];
                    using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    using var gate = new SemaphoreSlim(slots, slots);
                    for (int i = 0; i < partitions.Length; i++)
                    {
                        string partitionId = partitions[i];
                        string partPath = PartitionFilePath(partsDir, jump.Name, partitionId);
                        partPaths[i] = partPath;
                        tasks[i] = ReadWhenFreeAsync(
                            gate,
                            client,
                            settings,
                            jump,
                            partitionId,
                            partPath,
                            budget,
                            linked.Token);
                    }

                    Totals[] results;
                    try
                    {
                        results = await Task.WhenAll(tasks);
                    }
                    catch (Exception ex)
                    {
                        linked.Cancel();
                        try
                        {
                            await Task.WhenAll(tasks);
                        }
                        catch (Exception)
                        {
                            // The original failure is reported below. This wait lets the other partitions finish cancelling.
                        }

                        JoinPartitionFiles(settings.OutputPath, partsDir, partitions, partPaths, replaceOutput);
                        replaceOutput = false;
                        if (IsCancellation(ex))
                            throw new OperationCanceledException("Stopped.", ex);

                        throw;
                    }

                    long keptOnJump = 0;
                    foreach (Totals totals in results)
                    {
                        keptTotal += totals.Kept;
                        keptOnJump += totals.Kept;
                        droppedTotal += totals.Dropped;
                        readTotal += totals.Read;
                    }

                    JoinPartitionFiles(settings.OutputPath, partsDir, partitions, partPaths, replaceOutput);
                    replaceOutput = false;
                    if (JumpExportFull(jump, keptOnJump) || budget.Exhausted)
                        Log("[" + jump.Name + "] stopped after " + keptOnJump + " exported lines.");
                    if (ExportFull(settings.StopAfterExported, keptTotal))
                    {
                        stopRun = true;
                        break;
                    }
                }

                if (stopRun)
                    Log("Stopped after " + keptTotal + " exported lines.");
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Console.Error.WriteLine("Output may be partial.");
                throw;
            }
            finally
            {
                // Empty once every window is merged. If a merge failed, the folder stays with its files.
                RemoveEmptyDirectory(partsDir);
            }

            Console.Error.WriteLine(
                "Done. Read " + readTotal + ", kept " + keptTotal + ", dropped " + droppedTotal + ".");
            if (settings.OutputPath != "-")
                Console.Error.WriteLine("Wrote " + keptTotal + " events to " + System.IO.Path.GetFullPath(settings.OutputPath));
        }

        private static async Task<Totals> ReadWhenFreeAsync(
            SemaphoreSlim gate,
            EventHubConsumerClient client,
            AppSettings settings,
            Jump jump,
            string partitionId,
            string partPath,
            ExportBudget budget,
            CancellationToken cancellationToken)
        {
            await gate.WaitAsync(cancellationToken);
            try
            {
                if (budget.Exhausted)
                {
                    Log("[" + jump.Name + " p" + partitionId + "] skipped, the line cap is already reached.");
                    return default;
                }

                return await ReadPartitionAsync(client, settings, jump, partitionId, partPath, budget, cancellationToken);
            }
            finally
            {
                gate.Release();
            }
        }

        private static async Task<Totals> ReadPartitionAsync(
            EventHubConsumerClient client,
            AppSettings settings,
            Jump jump,
            string partitionId,
            string partPath,
            ExportBudget budget,
            CancellationToken cancellationToken)
        {
            using EventJsonWriter writer = EventJsonWriter.Create(partPath);
            string tag = "[" + jump.Name + " p" + partitionId + "]";
            PartitionProperties props = await client.GetPartitionPropertiesAsync(partitionId, cancellationToken);
            if (props.IsEmpty)
            {
                Log(tag + " empty.");
                return default;
            }

            DateSeeker.SeekResult seek = await DateSeeker.SeekAsync(
                client,
                partitionId,
                props.BeginningSequenceNumber,
                props.LastEnqueuedSequenceNumber,
                jump.From,
                cancellationToken,
                (step, requested, probe) => LogStep(tag, step, requested, probe));

            if (seek.Sequence is not long start)
            {
                Log(tag + " no start (" + seek.Reason + ", " + seek.Steps + " steps).");
                return default;
            }

            string landedAt = seek.Time is DateTimeOffset foundAt ? Format(foundAt) : "unknown";
            Log(tag + " seek " + Format(jump.From) + " -> seq " + start +
                " at " + landedAt + " (" + seek.Steps + " steps).");

            DateTimeOffset? seekCap = null;
            TimeSpan? afterSeek = jump.MaxTimeAfterSeek ?? settings.MaxTimeAfterSeek;
            if (afterSeek is TimeSpan span && seek.Time is DateTimeOffset landed)
            {
                seekCap = AddSpan(landed, span);
                Log(tag + " read until " + Format(seekCap.Value) + " (" + span + " after seek).");
            }

            var options = new ReadEventOptions
            {
                MaximumWaitTime = TimeSpan.FromSeconds(settings.ReadWaitSeconds),
            };
            if (Jumps.ReadCacheEvents is int cacheEvents)
                options.CacheEventCount = cacheEvents;
            if (Jumps.ReadPrefetchEvents is int prefetchEvents)
                options.PrefetchCount = prefetchEvents;
            EventPosition position = EventPosition.FromSequenceNumber(start, isInclusive: true);

            long read = 0;
            long kept = 0;
            long dropped = 0;
            long before = 0;
            string stop = "end";
            DateTimeOffset? windowEnd = seekCap;
            if (jump.Until is DateTimeOffset untilEnd && (windowEnd is not DateTimeOffset end || untilEnd < end))
                windowEnd = untilEnd;
            DateTime nextProgress = DateTime.MinValue;

            void Report(DateTimeOffset eventTime)
            {
                DateTime now = DateTime.UtcNow;
                if (now < nextProgress)
                    return;

                nextProgress = now.AddMinutes(2);
                string where = Format(eventTime);
                if (windowEnd is DateTimeOffset limit)
                {
                    TimeSpan remain = limit - eventTime;
                    if (remain < TimeSpan.Zero)
                        remain = TimeSpan.Zero;
                    where += ", " + FormatRemain(remain) + " of event time left, until " + Format(limit);
                }

                Log(tag + " at " + where + ". read " + read + ", kept " + kept + ", dropped " + dropped + ".");
            }

            IAsyncEnumerator<PartitionEvent> enumerator = client
                .ReadEventsFromPartitionAsync(partitionId, position, options, cancellationToken)
                .GetAsyncEnumerator(cancellationToken);
            long lastSequence = start - 1;
            int stalls = 0;
            long reopens = 0;
            try
            {
            while (await enumerator.MoveNextAsync())
            {
                cancellationToken.ThrowIfCancellationRequested();
                EventData data = enumerator.Current.Data;
                if (data == null)
                {
                    // An empty wait is not the end of the partition. Under load the service can
                    // take longer than the wait to send the next batch. Only stop when this
                    // partition has nothing newer than what was already read.
                    PartitionProperties head = await client.GetPartitionPropertiesAsync(partitionId, cancellationToken);
                    if (head.IsEmpty || head.LastEnqueuedSequenceNumber <= lastSequence)
                    {
                        stop = "idle";
                        break;
                    }

                    stalls++;
                    if (stalls > MaxStalls)
                    {
                        stop = "stalled";
                        Log(tag + " STALLED: no events for " + stalls + " waits at seq " + lastSequence +
                            " but the partition has data up to " + head.LastEnqueuedSequenceNumber + ". Stopping this partition.");
                        break;
                    }

                    reopens++;
                    if (reopens <= 3 || reopens % 100 == 0)
                    {
                        Log(tag + " no event within " + settings.ReadWaitSeconds + "s at seq " + lastSequence +
                            " (partition head " + head.LastEnqueuedSequenceNumber + "). Reopening the read, reopen " + reopens + ".");
                    }

                    await enumerator.DisposeAsync();
                    enumerator = client
                        .ReadEventsFromPartitionAsync(
                            partitionId,
                            EventPosition.FromSequenceNumber(lastSequence + 1, isInclusive: true),
                            options,
                            cancellationToken)
                        .GetAsyncEnumerator(cancellationToken);
                    continue;
                }

                stalls = 0;
                lastSequence = data.SequenceNumber;
                DateTimeOffset time = DateSeeker.Clock(data);
                if (seekCap is DateTimeOffset cap && time >= cap)
                {
                    stop = "seek";
                    break;
                }

                if (jump.Until is DateTimeOffset until && time >= until)
                {
                    stop = "until";
                    break;
                }

                if (time < jump.From)
                {
                    before++;
                    Report(time);
                    continue;
                }

                read++;
                // A gzip body is unpacked once here. The text search and the output both use the unpacked bytes.
                if (!PassesBodyFilter(data, out byte[]? unpacked))
                {
                    dropped++;
                    Report(time);
                    continue;
                }

                SkimEvent skim;
                try
                {
                    skim = SkimEvent.From(jump.Name, partitionId, data, unpacked);
                }
                catch (Exception ex)
                {
                    throw new InvalidOperationException(
                        "Could not read partition " + partitionId + " sequence " + data.SequenceNumber + ". " + ex.Message,
                        ex);
                }

                bool keep;
                try
                {
                    keep = Filters.Keep(skim);
                }
                catch (Exception ex)
                {
                    throw new InvalidOperationException(
                        "Filters.Keep threw on partition " + partitionId + " sequence " + data.SequenceNumber + ".",
                        ex);
                }

                if (!keep)
                {
                    dropped++;
                }
                else if (!budget.TryTake())
                {
                    stop = "max";
                    break;
                }
                else
                {
                    writer.Write(skim);
                    kept++;
                }

                Report(time);
            }
            }
            finally
            {
                await enumerator.DisposeAsync();
            }

            string summary = tag + " read " + read + ", kept " + kept + ", dropped " + dropped + ", stop " + stop + ".";
            if (before > 0)
                summary += " Skipped " + before + " events before the window.";
            if (reopens > 0)
                summary += " Reopened the read " + reopens + " times.";

            Log(summary);
            return new Totals(read, kept, dropped);
        }

        /// <summary>
        /// Joins one window's partition files, in partition order, into the output. The partition
        /// files and the joined staging file all live in <paramref name="partsDir"/>. They are
        /// deleted once the output has been written. If the merge throws, they are kept.
        /// </summary>
        /// <summary>
        /// Runs the body text filter. A gzip body is unpacked first and returned in
        /// <paramref name="unpacked"/> (null when the body is not gzip), so it is not unpacked twice.
        /// </summary>
        private static bool PassesBodyFilter(EventData data, out byte[]? unpacked)
        {
            ReadOnlyMemory<byte> raw = data.EventBody == null ? ReadOnlyMemory<byte>.Empty : data.EventBody.ToMemory();
            unpacked = BodyDecoder.TryGunzip(raw);
            if (unpacked != null)
                return Filters.PassesBodyText(unpacked);

            return Filters.PassesBodyText(raw.Span);
        }

        private static void JoinPartitionFiles(
            string outputPath, string partsDir, string[] partitions, string[] partPaths, bool replace)
        {
            Directory.CreateDirectory(partsDir);
            string joinedPath = Path.Combine(partsDir, "joined.jsonl");

            using (var joined = new StreamWriter(joinedPath, append: false, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false)))
            {
                for (int i = 0; i < partPaths.Length; i++)
                {
                    if (!File.Exists(partPaths[i]))
                        continue;

                    foreach (string line in File.ReadLines(partPaths[i]))
                        joined.WriteLine(line);
                }
            }

            if (outputPath == "-")
            {
                using var stdout = new StreamWriter(
                    Console.OpenStandardOutput(),
                    new UTF8Encoding(encoderShouldEmitUTF8Identifier: false),
                    bufferSize: 16 * 1024,
                    leaveOpen: true);
                foreach (string line in File.ReadLines(joinedPath))
                    stdout.WriteLine(line);
                stdout.Flush();
                File.Delete(joinedPath);
                DeletePartFiles(partPaths);
                return;
            }

            string full = Path.GetFullPath(outputPath);
            if (replace || !File.Exists(full))
            {
                File.Move(joinedPath, full, overwrite: true);
                Log("Joined " + partitions.Length + " partition files into " + full + ".");
            }
            else
            {
                using (var destination = new FileStream(full, FileMode.Append, FileAccess.Write, FileShare.Read))
                using (var source = File.OpenRead(joinedPath))
                    source.CopyTo(destination);
                File.Delete(joinedPath);
                Log("Appended " + partitions.Length + " partition files to " + full + ".");
            }

            DeletePartFiles(partPaths);
        }

        /// <summary>
        /// The folder for intermediary partition files. Next to the output it is
        /// <c>&lt;output name&gt;.parts</c>. For stdout output it is a new folder under the temp path.
        /// </summary>
        private static string PartsDirectory(string outputPath)
        {
            if (outputPath == "-")
                return Path.Combine(Path.GetTempPath(), "hubskimmer-" + Guid.NewGuid().ToString("N"));

            string full = Path.GetFullPath(outputPath);
            string? directory = Path.GetDirectoryName(full);
            if (string.IsNullOrEmpty(directory))
                directory = Directory.GetCurrentDirectory();

            return Path.Combine(directory, Path.GetFileNameWithoutExtension(full) + ".parts");
        }

        private static string PartitionFilePath(string partsDir, string jumpName, string partitionId)
        {
            return Path.Combine(partsDir, FileToken(jumpName) + ".p" + partitionId + ".jsonl");
        }

        private static void DeletePartFiles(string[] partPaths)
        {
            foreach (string path in partPaths)
            {
                if (File.Exists(path))
                    File.Delete(path);
            }
        }

        /// <summary>
        /// Removes leftover .jsonl files that an earlier run that was killed may have left in the
        /// parts folder. Only .jsonl files are touched, so nothing else in a folder of that name is lost.
        /// </summary>
        private static void ClearPartsDirectory(string partsDir)
        {
            if (!Directory.Exists(partsDir))
                return;

            try
            {
                foreach (string file in Directory.GetFiles(partsDir, "*.jsonl", SearchOption.TopDirectoryOnly))
                    File.Delete(file);
                RemoveEmptyDirectory(partsDir);
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                Log("Could not clear the old partition files in " + partsDir + ". " + ex.Message);
            }
        }

        /// <summary>Deletes the folder only when it is empty. Anything left in it stays.</summary>
        private static void RemoveEmptyDirectory(string path)
        {
            try
            {
                if (Directory.Exists(path))
                    Directory.Delete(path, recursive: false);
            }
            catch (Exception ex) when (ex is IOException || ex is UnauthorizedAccessException)
            {
                // Not empty, or in use. Leaving it is safe.
            }
        }

        private static string FileToken(string value)
        {
            var builder = new StringBuilder(value.Length);
            foreach (char c in value)
                builder.Append(char.IsAsciiLetterOrDigit(c) || c == '-' || c == '_' ? c : '_');

            return builder.Length == 0 ? "jump" : builder.ToString();
        }

        private static bool IsCancellation(Exception ex)
        {
            if (ex is OperationCanceledException)
                return true;

            if (ex is AggregateException aggregate)
            {
                foreach (Exception inner in aggregate.InnerExceptions)
                {
                    if (!IsCancellation(inner))
                        return false;
                }

                return aggregate.InnerExceptions.Count > 0;
            }

            return ex.InnerException != null && IsCancellation(ex.InnerException);
        }

        private static void Log(string message)
        {
            lock (LogLock)
                Console.Error.WriteLine(message);
        }

        private static void LogStep(string tag, int step, long requested, DateSeeker.Probe probe)
        {
            if (!Jumps.LogSearchSteps)
                return;

            if (!probe.Exists)
            {
                Log(tag + " step " + step + ": start " + requested + " -> none");
                return;
            }

            Log(tag + " step " + step + ": start " + requested + " -> seq " + probe.Sequence + " " + Format(probe.Time));
        }

        private static void PrintPlan(AppSettings settings)
        {
            string settingsFrom = settings.LoadedFrom ?? "(command line)";
            Console.Error.WriteLine("HubSkimmer");
            Console.Error.WriteLine("  settings : " + settingsFrom);
            string hub = string.IsNullOrWhiteSpace(settings.EventHubName) ? "(not set)" : settings.EventHubName;
            Console.Error.WriteLine("  hub      : " + hub);
            Console.Error.WriteLine("  group    : " + settings.ConsumerGroup);
            Console.Error.WriteLine("  output   : " + settings.OutputPath);
            Console.Error.WriteLine("  idle     : " + settings.ReadWaitSeconds + "s ends a partition read");
            Console.Error.WriteLine(
                "  parallel : " + Math.Max(1, settings.MaxConcurrentPartitions ?? Jumps.MaxConcurrentPartitions) +
                " partitions at a time (a window can set its own)");
            Console.Error.WriteLine(
                "  batch    : cache " + (Jumps.ReadCacheEvents?.ToString(CultureInfo.InvariantCulture) ?? "SDK default") +
                ", prefetch " + (Jumps.ReadPrefetchEvents?.ToString(CultureInfo.InvariantCulture) ?? "SDK default"));
            string partitionLine = settings.Partitions.Length == 0
                ? "all"
                : string.Join(", ", settings.Partitions);
            Console.Error.WriteLine("  partitions : " + partitionLine + " (read together, then joined)");
            Console.Error.WriteLine("  clock    : " + DateSeeker.ClockName + " (DateSeeker.Clock)");
            Console.Error.WriteLine("  windows  : " + settings.Plan.Count + " (settings.conf [jump] sections)");
            string bodyFilter = settings.BodyContainsAny.Length == 0
                ? "none"
                : "body contains any of " + string.Join(", ", settings.BodyContainsAny);
            Console.Error.WriteLine("  filters  : " + bodyFilter + ", then Filters.Keep");
            Console.Error.WriteLine("  export   : " + FormatExport(settings.StopAfterExported));
            Console.Error.WriteLine("  after seek: " + FormatAfterSeek(settings.MaxTimeAfterSeek));
            foreach (Jump jump in settings.Plan)
            {
                TimeSpan? afterSeek = jump.MaxTimeAfterSeek ?? settings.MaxTimeAfterSeek;
                string until;
                if (jump.Until is DateTimeOffset absoluteEnd)
                    until = Format(absoluteEnd);
                else if (afterSeek is TimeSpan after)
                    until = after + " after seek";
                else
                    until = "newest";
                string parts = jump.Partitions is { Length: > 0 }
                    ? string.Join(",", jump.Partitions)
                    : "from settings";
                string cap = "";
                if (jump.MaxKept is int maxKept)
                    cap += ", max " + maxKept + " kept";
                if (jump.StopAfterExported is int lines)
                    cap += ", stop after " + lines + " lines";
                if (jump.Until.HasValue && jump.MaxTimeAfterSeek is TimeSpan span)
                    cap += ", " + span + " after seek";
                if (jump.MaxConcurrentPartitions is int concurrent)
                    cap += ", " + concurrent + " partitions at a time";
                Console.Error.WriteLine(
                    "    - " + jump.Name + ": " + Format(jump.From) + " -> " + until + "  partitions " + parts + cap);
            }
        }

        private static void ValidateJumps(AppSettings settings)
        {
            List<Jump> plan = settings.Plan;
            if (plan.Count == 0)
                throw new SettingsException("No date windows. Add a [jump NAME] section with From to settings.conf.");

            RequireExportCount(settings.StopAfterExported, "StopAfterExported");
            RequireSpan(settings.MaxTimeAfterSeek, "MaxTimeAfterSeek");

            var names = new HashSet<string>(StringComparer.Ordinal);
            for (int i = 0; i < plan.Count; i++)
            {
                Jump jump = plan[i];
                if (!names.Add(jump.Name))
                    throw new SettingsException("Jump name '" + jump.Name + "' is used more than once.");
                if (!jump.HasFrom)
                    throw new SettingsException("Jump '" + jump.Name + "' needs a From date in settings.conf.");
                if (jump.Until is DateTimeOffset until && until <= jump.From)
                    throw new SettingsException("Jump '" + jump.Name + "' has Until at or before From. Until is exclusive.");
                if (jump.MaxKept is int maxKept && maxKept < 1)
                    throw new SettingsException("Jump '" + jump.Name + "' MaxKept must be at least 1.");
                RequireExportCount(jump.StopAfterExported, "Jump '" + jump.Name + "' StopAfterExported");
                RequireSpan(jump.MaxTimeAfterSeek, "Jump '" + jump.Name + "' MaxTimeAfterSeek");
            }
        }

        private static void RequireExportCount(int? value, string label)
        {
            if (value is int count && count < 1)
                throw new SettingsException(label + " must be at least 1.");
        }

        private static void RequireSpan(TimeSpan? value, string label)
        {
            if (value is TimeSpan span && span <= TimeSpan.Zero)
                throw new SettingsException(label + " must be greater than zero.");
        }

        private static bool ExportFull(int? cap, long kept)
        {
            return cap is int count && kept >= count;
        }

        /// <summary>Partitions read at once for a window: its own setting, else the global one, else the code default.</summary>
        private static int ConcurrentPartitions(AppSettings settings, Jump jump)
        {
            return Math.Max(1, jump.MaxConcurrentPartitions ?? settings.MaxConcurrentPartitions ?? Jumps.MaxConcurrentPartitions);
        }

        private static long ExportRoom(AppSettings settings, Jump jump, long keptTotal, long keptOnJump)
        {
            long room = long.MaxValue;
            if (settings.StopAfterExported is int global)
                room = Math.Min(room, Math.Max(0L, global - keptTotal));
            if (jump.StopAfterExported is int jumpCap)
                room = Math.Min(room, Math.Max(0L, jumpCap - keptOnJump));
            if (jump.MaxKept is int maxKept)
                room = Math.Min(room, Math.Max(0L, maxKept - keptOnJump));
            return room;
        }

        private static bool JumpExportFull(Jump jump, long keptOnJump)
        {
            return ExportFull(jump.StopAfterExported, keptOnJump) || ExportFull(jump.MaxKept, keptOnJump);
        }

        private static readonly object LogLock = new object();

        /// <summary>Empty waits in a row, while the partition still has newer events, before giving up on it.</summary>
        private const int MaxStalls = 20;

        private sealed class ExportBudget
        {
            private long _left;
            private readonly bool _unlimited;

            public ExportBudget(long room)
            {
                _unlimited = room >= long.MaxValue / 2;
                _left = room;
            }

            public bool Exhausted
            {
                get { return !_unlimited && Volatile.Read(ref _left) <= 0; }
            }

            public bool TryTake()
            {
                if (_unlimited)
                    return true;

                while (true)
                {
                    long current = Volatile.Read(ref _left);
                    if (current <= 0)
                        return false;

                    if (Interlocked.CompareExchange(ref _left, current - 1, current) == current)
                        return true;
                }
            }
        }

        private static DateTimeOffset AddSpan(DateTimeOffset origin, TimeSpan span)
        {
            try
            {
                return origin + span;
            }
            catch (ArgumentOutOfRangeException)
            {
                return DateTimeOffset.MaxValue;
            }
        }

        private static string FormatExport(int? value)
        {
            return value is int count ? "stop after " + count + " lines" : "no line cap";
        }

        private static string FormatAfterSeek(TimeSpan? value)
        {
            return value is TimeSpan span ? span + " after the landed event" : "no time cap";
        }

        private static string[] SelectPartitions(Jump jump, AppSettings settings, string[] hubPartitions)
        {
            string[] preferred;
            if (jump.Partitions is { Length: > 0 })
                preferred = jump.Partitions;
            else if (settings.Partitions.Length > 0)
                preferred = settings.Partitions;
            else
                preferred = hubPartitions;

            var settingsFilter = settings.Partitions.Length > 0
                ? new HashSet<string>(settings.Partitions, StringComparer.Ordinal)
                : null;

            var result = new List<string>();
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (string raw in preferred)
            {
                if (string.IsNullOrWhiteSpace(raw))
                    continue;

                string id = raw.Trim();
                if (!seen.Add(id))
                    continue;
                if (settingsFilter != null && !settingsFilter.Contains(id))
                    continue;

                result.Add(id);
            }

            return result.ToArray();
        }

        private static void EnsureKnown(string[] requested, string[] hubPartitions, string label, string hubName)
        {
            if (requested == null || requested.Length == 0)
                return;

            var hub = new HashSet<string>(hubPartitions, StringComparer.Ordinal);
            foreach (string raw in requested)
            {
                string id = raw == null ? "" : raw.Trim();
                if (id.Length == 0 || hub.Contains(id))
                    continue;

                throw new SettingsException(
                    label + " partition '" + id + "' is not on hub '" + hubName + "'. Available: " +
                    string.Join(", ", hubPartitions) + ".");
            }
        }

        private static int ComparePartitionIds(string left, string right)
        {
            bool leftNumber = long.TryParse(left, NumberStyles.Integer, CultureInfo.InvariantCulture, out long leftValue);
            bool rightNumber = long.TryParse(right, NumberStyles.Integer, CultureInfo.InvariantCulture, out long rightValue);
            if (leftNumber && rightNumber)
                return leftValue.CompareTo(rightValue);

            return string.CompareOrdinal(left, right);
        }

        private static string Format(DateTimeOffset value)
        {
            return value.ToUniversalTime().ToString("yyyy-MM-dd HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
        }

        private static string FormatRemain(TimeSpan remain)
        {
            int minutes = (int)remain.TotalMinutes;
            if (minutes >= 60)
                return (minutes / 60) + "h " + (minutes % 60) + "m";
            if (minutes >= 1)
                return minutes + "m";

            return (int)remain.TotalSeconds + "s";
        }

        private readonly struct Totals
        {
            public Totals(long read, long kept, long dropped)
            {
                Read = read;
                Kept = kept;
                Dropped = dropped;
            }

            public long Read { get; }
            public long Kept { get; }
            public long Dropped { get; }
        }
    }
}
