using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace HubSkimmer
{
    /// <summary>
    /// One json object per line. A path of "-" writes to stdout.
    /// An existing file is replaced.
    /// </summary>
    internal sealed class EventJsonWriter : IDisposable
    {
        private static readonly JsonSerializerOptions Options = new JsonSerializerOptions
        {
            Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        };

        private readonly StreamWriter _writer;

        private EventJsonWriter(StreamWriter writer)
        {
            _writer = writer;
        }

        public static EventJsonWriter Create(string outputPath)
        {
            if (outputPath == "-")
            {
                var stdout = new StreamWriter(
                    Console.OpenStandardOutput(),
                    new UTF8Encoding(encoderShouldEmitUTF8Identifier: false),
                    bufferSize: 16 * 1024,
                    leaveOpen: true)
                {
                    AutoFlush = true,
                };
                return new EventJsonWriter(stdout);
            }

            string fullPath = Path.GetFullPath(outputPath);
            string? directory = Path.GetDirectoryName(fullPath);
            if (!string.IsNullOrEmpty(directory))
                Directory.CreateDirectory(directory);

            var file = new StreamWriter(fullPath, append: false, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false))
            {
                AutoFlush = true,
            };
            return new EventJsonWriter(file);
        }

        public void Write(SkimEvent ev)
        {
            _writer.WriteLine(ToJson(ev));
        }

        public void Dispose()
        {
            _writer.Flush();
            _writer.Dispose();
        }

        internal static void SelfCheck()
        {
            var ev = new SkimEvent
            {
                Jump = "edit-me",
                PartitionId = "0",
                SequenceNumber = 10,
                Offset = "100",
                EnqueuedTime = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero),
                Body = "{\"a\":1}",
                BodyEncoding = "utf8",
                Properties = new Dictionary<string, object> { ["eventType"] = "invoice" },
                SystemProperties = new Dictionary<string, object>(),
            };

            using JsonDocument doc = JsonDocument.Parse(ToJson(ev));
            JsonElement root = doc.RootElement;
            if (root.GetProperty("jump").GetString() != "edit-me"
                || root.GetProperty("sequenceNumber").GetInt64() != 10
                || root.GetProperty("body").GetString() != "{\"a\":1}"
                || root.GetProperty("properties").GetProperty("eventType").GetString() != "invoice")
            {
                throw new InvalidOperationException("jsonl self-check failed: " + ToJson(ev));
            }
        }

        private static string ToJson(SkimEvent ev)
        {
            string? body = ev.BodyEncoding == "utf8" ? ev.Body : Convert.ToBase64String(ev.BodyBytes ?? Array.Empty<byte>());
            var line = new Line
            {
                Jump = ev.Jump,
                PartitionId = ev.PartitionId,
                SequenceNumber = ev.SequenceNumber,
                Offset = ev.Offset,
                EnqueuedTime = ev.EnqueuedTime,
                PartitionKey = ev.PartitionKey,
                ContentType = ev.ContentType,
                MessageId = ev.MessageId,
                CorrelationId = ev.CorrelationId,
                Properties = AsStrings(ev.Properties),
                SystemProperties = AsStrings(ev.SystemProperties),
                BodyEncoding = ev.BodyEncoding,
                BodyCompression = ev.BodyCompression,
                Body = body,
            };

            return JsonSerializer.Serialize(line, Options);
        }

        private static Dictionary<string, string> AsStrings(IReadOnlyDictionary<string, object> source)
        {
            var map = new Dictionary<string, string>(StringComparer.Ordinal);
            if (source == null)
                return map;

            foreach (KeyValuePair<string, object> pair in source)
                map[pair.Key] = FormatValue(pair.Value);

            return map;
        }

        private static string FormatValue(object value)
        {
            switch (value)
            {
                case null:
                    return "";
                case string text:
                    return text;
                case DateTimeOffset dto:
                    return dto.ToString("O", CultureInfo.InvariantCulture);
                case DateTime dt:
                    return dt.ToString("O", CultureInfo.InvariantCulture);
                case byte[] bytes:
                    return Convert.ToBase64String(bytes);
                case bool flag:
                    return flag ? "true" : "false";
                case IFormattable formattable:
                    return formattable.ToString(null, CultureInfo.InvariantCulture);
                default:
                    return value.ToString() ?? "";
            }
        }

        private sealed class Line
        {
            public string? Jump { get; set; }
            public string? PartitionId { get; set; }
            public long SequenceNumber { get; set; }
            public string? Offset { get; set; }
            public DateTimeOffset EnqueuedTime { get; set; }
            public string? PartitionKey { get; set; }
            public string? ContentType { get; set; }
            public string? MessageId { get; set; }
            public string? CorrelationId { get; set; }
            public Dictionary<string, string>? Properties { get; set; }
            public Dictionary<string, string>? SystemProperties { get; set; }
            public string? BodyEncoding { get; set; }
            public string? BodyCompression { get; set; }
            public string? Body { get; set; }
        }
    }
}
