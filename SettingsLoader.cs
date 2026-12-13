using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;

namespace HubSkimmer
{
    internal sealed class AppSettings
    {
        public string ConnectionString { get; set; } = "";
        public string EventHubName { get; set; } = "";
        public string ConsumerGroup { get; set; } = "";
        public string OutputPath { get; set; } = "events.jsonl";
        public string[] Partitions { get; set; } = Array.Empty<string>();
        public int ReadWaitSeconds { get; set; } = 5;

        /// <summary>Keep events whose raw body contains any of these. Empty keeps every event.</summary>
        public string[] BodyContainsAny { get; set; } = Array.Empty<string>();

        /// <summary>Stop the whole run after this many written lines. Null does not cap.</summary>
        public int? StopAfterExported { get; set; }

        /// <summary>Default seek span for every window. A window's own value replaces it.</summary>
        public TimeSpan? MaxTimeAfterSeek { get; set; }

        /// <summary>
        /// Default for how many partitions of one window are read at the same time.
        /// Null uses <see cref="Jumps.MaxConcurrentPartitions"/>. A window's own value replaces it.
        /// </summary>
        public int? MaxConcurrentPartitions { get; set; }

        /// <summary>The date windows, in the order listed in settings.conf.</summary>
        public List<Jump> Plan { get; } = new List<Jump>();

        public string? LoadedFrom { get; set; }
        public bool PlanOnly { get; set; }
    }

    internal sealed class SettingsException : Exception
    {
        public SettingsException(string message) : base(message)
        {
        }
    }

    /// <summary>
    /// Loads settings.conf, then applies command line arguments over it.
    /// The hub values match the consumer: connection string, hub name, consumer group.
    /// </summary>
    internal static class SettingsLoader
    {
        public static bool TryLoad(string[] args, out AppSettings? settings)
        {
            settings = null;
            CliArgs cli = CliArgs.Parse(args);
            if (cli.Help)
            {
                PrintUsage();
                return false;
            }

            settings = new AppSettings();
            string? path = ResolveSettingsPath(cli.SettingsPath, cli.SettingsPathWasSet);
            if (path != null)
            {
                ApplyFile(settings, path);
                settings.LoadedFrom = path;
            }

            if (cli.Connection != null)
                settings.ConnectionString = cli.Connection;
            if (cli.Hub != null)
                settings.EventHubName = cli.Hub;
            if (cli.ConsumerGroup != null)
                settings.ConsumerGroup = cli.ConsumerGroup;
            if (cli.Output != null)
                settings.OutputPath = cli.Output;
            if (cli.Partitions != null)
                settings.Partitions = ParsePartitions(cli.Partitions);
            if (cli.ReadWaitSeconds != null)
                settings.ReadWaitSeconds = ParseWait(cli.ReadWaitSeconds, "command line");

            settings.PlanOnly = cli.PlanOnly;
            Validate(settings);
            return true;
        }

        public static void PrintUsage()
        {
            Console.WriteLine(
@"HubSkimmer reads Event Hub events for the [jump] windows in settings.conf.

Usage:
  HubSkimmer [options]

Options:
  --settings <path>          Settings file. Default: settings.conf
  --connection <string>      EVENT_HUB_CONNECTION_STRING
  --hub <name>               EVENT_HUB_NAME
  --consumer-group <name>    EVENT_HUB_CONSUMER_GROUP_NAME. Default: $Default
  --output <path>            jsonl file, or - for stdout. Default: events.jsonl
  --partitions <ids>         Comma-separated partition ids. Default: all
  --read-wait-seconds <n>    Idle time that ends a partition read. Default: 5
  --plan                     Print the windows and exit without connecting
  --help                     Show this help

Command line values override settings.conf.
Date windows: [jump NAME] sections in settings.conf (From, Until, MaxTimeAfterSeek, ...)
Which events to keep: BodyContainsAny in settings.conf, and Filters.Keep in Filters.cs
Clock used to seek: DateSeeker.Clock");
        }

        private static string? ResolveSettingsPath(string? requested, bool explicitPath)
        {
            if (explicitPath)
            {
                if (string.IsNullOrWhiteSpace(requested) || !File.Exists(requested))
                    throw new SettingsException("Settings file not found: " + requested);

                return Path.GetFullPath(requested);
            }

            string cwd = Path.Combine(Directory.GetCurrentDirectory(), "settings.conf");
            if (File.Exists(cwd))
                return Path.GetFullPath(cwd);

            string besideExe = Path.Combine(AppContext.BaseDirectory, "settings.conf");
            if (File.Exists(besideExe))
                return Path.GetFullPath(besideExe);

            return null;
        }

        private static void ApplyFile(AppSettings settings, string path)
        {
            Jump? current = null;
            foreach (string raw in File.ReadAllLines(path))
            {
                string line = raw.Trim();
                if (line.Length == 0 || line[0] == '#' || line[0] == ';')
                    continue;

                if (line[0] == '[')
                {
                    current = StartJump(settings, line, path);
                    continue;
                }

                int eq = line.IndexOf('=');
                if (eq <= 0)
                    throw new SettingsException("Bad line in " + path + ": " + raw);

                string key = line.Substring(0, eq).Trim();
                string value = line.Substring(eq + 1).Trim();
                if (value.Length >= 2 && value[0] == '"' && value[value.Length - 1] == '"')
                    value = value.Substring(1, value.Length - 2);

                if (current != null)
                    ApplyJumpKey(current, key, value, path);
                else
                    ApplyKey(settings, key, value, path);
            }
        }

        /// <summary>Reads a <c>[jump NAME]</c> header and adds the window to the plan.</summary>
        private static Jump StartJump(AppSettings settings, string line, string path)
        {
            if (line[line.Length - 1] != ']')
                throw new SettingsException("Bad section in " + path + ": " + line);

            string inner = line.Substring(1, line.Length - 2).Trim();
            string name = inner;
            if (inner.StartsWith("jump", StringComparison.OrdinalIgnoreCase))
            {
                string rest = inner.Substring(4);
                if (rest.Length == 0 || rest[0] == ':' || char.IsWhiteSpace(rest[0]))
                    name = rest.TrimStart(':', ' ', '\t').Trim();
            }

            if (name.Length == 0)
                throw new SettingsException("Section in " + path + " needs a name, like [jump my-window]: " + line);

            var jump = new Jump { Name = name };
            settings.Plan.Add(jump);
            return jump;
        }

        private static void ApplyJumpKey(Jump jump, string key, string value, string path)
        {
            string where = "[jump " + jump.Name + "] in " + path;
            switch (key.ToLowerInvariant())
            {
                case "from":
                    jump.From = ParseDate(value, key, where);
                    jump.HasFrom = true;
                    break;
                case "until":
                    jump.Until = value.Length == 0 ? null : ParseDate(value, key, where);
                    break;
                case "maxtimeafterseek":
                    jump.MaxTimeAfterSeek = ParseOptionalSpan(value, key, where);
                    break;
                case "maxconcurrentpartitions":
                    jump.MaxConcurrentPartitions = ParseOptionalCount(value, key, where);
                    break;
                case "maxkept":
                    jump.MaxKept = ParseOptionalCount(value, key, where);
                    break;
                case "stopafterexported":
                    jump.StopAfterExported = ParseOptionalCount(value, key, where);
                    break;
                case "partitions":
                    string[] ids = ParsePartitions(value);
                    jump.Partitions = ids.Length == 0 ? null : ids;
                    break;
                default:
                    throw new SettingsException("Unknown jump setting '" + key + "' in " + where + ".");
            }
        }

        private static void ApplyKey(AppSettings settings, string key, string value, string path)
        {
            switch (key.ToLowerInvariant())
            {
                case "bodycontainsany":
                    // The key can repeat. Each line adds to the list.
                    settings.BodyContainsAny = settings.BodyContainsAny
                        .Concat(ParseList(value))
                        .Distinct(StringComparer.Ordinal)
                        .ToArray();
                    break;
                case "stopafterexported":
                    settings.StopAfterExported = ParseOptionalCount(value, key, path);
                    break;
                case "maxtimeafterseek":
                    settings.MaxTimeAfterSeek = ParseOptionalSpan(value, key, path);
                    break;
                case "maxconcurrentpartitions":
                    settings.MaxConcurrentPartitions = ParseOptionalCount(value, key, path);
                    break;
                case "event_hub_connection_string":
                case "connectionstring":
                case "connection":
                    settings.ConnectionString = value;
                    break;
                case "event_hub_name":
                case "eventhubname":
                case "eventhub":
                case "hub":
                    settings.EventHubName = value;
                    break;
                case "event_hub_consumer_group_name":
                case "consumergroup":
                case "group":
                    settings.ConsumerGroup = value;
                    break;
                case "output":
                case "outputpath":
                    settings.OutputPath = value;
                    break;
                case "partitions":
                    settings.Partitions = ParsePartitions(value);
                    break;
                case "readwaitseconds":
                case "readwait":
                    settings.ReadWaitSeconds = ParseWait(value, path);
                    break;
                default:
                    throw new SettingsException("Unknown setting '" + key + "' in " + path + ".");
            }
        }

        private static void Validate(AppSettings settings)
        {
            if (string.IsNullOrWhiteSpace(settings.ConsumerGroup))
                settings.ConsumerGroup = EventHubConsumerClient.DefaultConsumerGroupName;

            if (string.IsNullOrWhiteSpace(settings.OutputPath))
                settings.OutputPath = "events.jsonl";

            if (settings.ReadWaitSeconds < 1 || settings.ReadWaitSeconds > 300)
                throw new SettingsException("ReadWaitSeconds must be from 1 to 300.");

            if (settings.PlanOnly && string.IsNullOrWhiteSpace(settings.ConnectionString))
                return;

            if (string.IsNullOrWhiteSpace(settings.ConnectionString))
                throw new SettingsException("EVENT_HUB_CONNECTION_STRING is required. Set it in settings.conf or pass --connection.");

            EventHubsConnectionStringProperties parsed;
            try
            {
                parsed = EventHubsConnectionStringProperties.Parse(settings.ConnectionString);
            }
            catch (Exception ex) when (ex is FormatException || ex is ArgumentException)
            {
                throw new SettingsException("EVENT_HUB_CONNECTION_STRING is not a valid Event Hubs connection string.");
            }

            if (string.IsNullOrWhiteSpace(settings.EventHubName))
                settings.EventHubName = parsed.EventHubName ?? "";

            if (string.IsNullOrWhiteSpace(settings.EventHubName))
                throw new SettingsException("EVENT_HUB_NAME is required, or include EntityPath in the connection string.");

            if (!string.IsNullOrEmpty(parsed.EventHubName)
                && !string.Equals(parsed.EventHubName, settings.EventHubName, StringComparison.OrdinalIgnoreCase))
            {
                Console.Error.WriteLine(
                    "Note: connection string EntityPath is '" + parsed.EventHubName + "'. Using hub '" + settings.EventHubName + "'.");
            }
        }

        private static string[] ParsePartitions(string value)
        {
            if (string.IsNullOrWhiteSpace(value))
                return Array.Empty<string>();

            string[] parts = value.Split(',');
            var list = new List<string>();
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (string part in parts)
            {
                string id = part.Trim();
                if (id.Length == 0)
                    continue;
                if (seen.Add(id))
                    list.Add(id);
            }

            return list.ToArray();
        }

        private static string[] ParseList(string value)
        {
            var list = new List<string>();
            foreach (string part in value.Split(','))
            {
                string item = part.Trim();
                if (item.Length > 0)
                    list.Add(item);
            }

            return list.ToArray();
        }

        private static DateTimeOffset ParseDate(string value, string key, string source)
        {
            if (!DateTimeOffset.TryParse(
                    value,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                    out DateTimeOffset date))
            {
                throw new SettingsException(
                    key + " in " + source + " is not a date. Use ISO 8601, like 2026-12-03T13:00:00Z.");
            }

            return date;
        }

        private static int? ParseOptionalCount(string value, string key, string source)
        {
            if (value.Length == 0)
                return null;

            if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int count) || count < 1)
                throw new SettingsException(key + " in " + source + " must be a whole number of at least 1, or empty.");

            return count;
        }

        private static readonly Regex SpanPart = new Regex(
            @"(\d+(?:\.\d+)?)\s*(d|h|m|s)",
            RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

        /// <summary>
        /// Reads a duration like <c>60m</c>, <c>1h30m</c>, <c>90s</c> or <c>01:00:00</c>.
        /// A bare number is rejected because its unit would be a guess. Empty means no span.
        /// </summary>
        private static TimeSpan? ParseOptionalSpan(string value, string key, string source)
        {
            if (value.Length == 0)
                return null;

            string compact = value.Replace(" ", "");
            MatchCollection parts = SpanPart.Matches(compact);
            if (parts.Count > 0 && string.Concat(parts.Select(p => p.Value.Replace(" ", ""))) == compact)
            {
                TimeSpan total = TimeSpan.Zero;
                foreach (Match part in parts)
                {
                    double amount = double.Parse(part.Groups[1].Value, CultureInfo.InvariantCulture);
                    switch (char.ToLowerInvariant(part.Groups[2].Value[0]))
                    {
                        case 'd': total += TimeSpan.FromDays(amount); break;
                        case 'h': total += TimeSpan.FromHours(amount); break;
                        case 'm': total += TimeSpan.FromMinutes(amount); break;
                        default: total += TimeSpan.FromSeconds(amount); break;
                    }
                }

                return total;
            }

            if (value.Contains(':') && TimeSpan.TryParse(value, CultureInfo.InvariantCulture, out TimeSpan span))
                return span;

            throw new SettingsException(
                key + " in " + source + " is not a duration. Use 60m, 1h30m, 90s or 01:00:00.");
        }

        private static int ParseWait(string value, string source)
        {
            if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int seconds))
                throw new SettingsException("ReadWaitSeconds in " + source + " is not a whole number.");

            return seconds;
        }

        private sealed class CliArgs
        {
            public bool Help { get; private set; }
            public bool SettingsPathWasSet { get; private set; }
            public string? SettingsPath { get; private set; }
            public string? Connection { get; private set; }
            public string? Hub { get; private set; }
            public string? ConsumerGroup { get; private set; }
            public string? Output { get; private set; }
            public string? Partitions { get; private set; }
            public string? ReadWaitSeconds { get; private set; }
            public bool PlanOnly { get; private set; }

            public static CliArgs Parse(string[] args)
            {
                var cli = new CliArgs();
                for (int i = 0; i < args.Length; i++)
                {
                    string arg = args[i];
                    if (arg == "--help" || arg == "-h" || arg == "/?" || arg == "-?")
                    {
                        cli.Help = true;
                        continue;
                    }

                    if (arg == "--plan")
                    {
                        cli.PlanOnly = true;
                        continue;
                    }

                    string name = arg;
                    string? inline = null;
                    int eq = arg.IndexOf('=');
                    if (arg.StartsWith("--", StringComparison.Ordinal) && eq > 2)
                    {
                        name = arg.Substring(0, eq);
                        inline = arg.Substring(eq + 1);
                    }

                    if (!TakesValue(name))
                        throw new SettingsException("Unknown argument '" + arg + "'.");

                    string value = inline ?? NextValue(args, ref i, name);
                    switch (name)
                    {
                        case "--settings":
                            cli.SettingsPathWasSet = true;
                            cli.SettingsPath = value;
                            break;
                        case "--connection":
                            cli.Connection = value;
                            break;
                        case "--hub":
                        case "--event-hub":
                            cli.Hub = value;
                            break;
                        case "--consumer-group":
                            cli.ConsumerGroup = value;
                            break;
                        case "--output":
                            cli.Output = value;
                            break;
                        case "--partitions":
                            cli.Partitions = value;
                            break;
                        case "--read-wait-seconds":
                            cli.ReadWaitSeconds = value;
                            break;
                        default:
                            throw new SettingsException("Unknown argument '" + arg + "'.");
                    }
                }

                return cli;
            }

            private static bool TakesValue(string name)
            {
                switch (name)
                {
                    case "--settings":
                    case "--connection":
                    case "--hub":
                    case "--event-hub":
                    case "--consumer-group":
                    case "--output":
                    case "--partitions":
                    case "--read-wait-seconds":
                        return true;
                    default:
                        return false;
                }
            }

            private static string NextValue(string[] args, ref int index, string name)
            {
                if (index + 1 >= args.Length)
                    throw new SettingsException("Missing value for " + name + ".");

                index++;
                string value = args[index];
                if (string.IsNullOrEmpty(value) || value.StartsWith("--", StringComparison.Ordinal))
                    throw new SettingsException("Missing value for " + name + ".");

                return value;
            }
        }
    }
}
