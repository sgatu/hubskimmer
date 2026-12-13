using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Azure.Messaging.EventHubs;

namespace HubSkimmer
{
    /// <summary>
    /// One event, flattened for <see cref="Filters.Keep"/> and for the jsonl line.
    /// </summary>
    internal sealed class SkimEvent
    {
        private static readonly UTF8Encoding Utf8 = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

        public string? Jump { get; init; }
        public string? PartitionId { get; init; }
        public long SequenceNumber { get; init; }
        public string? Offset { get; init; }
        public DateTimeOffset EnqueuedTime { get; init; }
        public string? PartitionKey { get; init; }
        public string? ContentType { get; init; }
        public string? MessageId { get; init; }
        public string? CorrelationId { get; init; }

        /// <summary>
        /// UTF-8 payload, or null when the bytes are not text. See <see cref="BodyBytes"/>.
        /// A gzip body is unpacked first, so this is the readable text (see <see cref="BodyCompression"/>).
        /// </summary>
        public string? Body { get; init; }

        /// <summary>
        /// Payload bytes. Empty when the event has no body. For a gzip body these are the
        /// unpacked bytes, not the compressed ones.
        /// </summary>
        public byte[] BodyBytes { get; init; } = Array.Empty<byte>();

        /// <summary>"utf8" or "base64". Matches how the jsonl line stores <see cref="Body"/>.</summary>
        public string? BodyEncoding { get; init; }

        /// <summary>"gzip" when the body arrived gzip-compressed and was unpacked. Null otherwise.</summary>
        public string? BodyCompression { get; init; }

        public IReadOnlyDictionary<string, object> Properties { get; init; } = new Dictionary<string, object>();
        public IReadOnlyDictionary<string, object> SystemProperties { get; init; } = new Dictionary<string, object>();

        /// <summary>
        /// A field on the JSON body. Looks in <c>data</c> first, then the root.
        /// The name match ignores case. Returns null when the body is not JSON or the field is missing.
        /// </summary>
        public string? DataField(string? name)
        {
            if (string.IsNullOrEmpty(Body) || string.IsNullOrEmpty(name))
                return null;

            try
            {
                using JsonDocument doc = JsonDocument.Parse(Body);
                JsonElement root = doc.RootElement;
                if (root.ValueKind != JsonValueKind.Object)
                    return null;

                if (root.TryGetProperty("data", out JsonElement data) && TryField(data, name, out string? fromData))
                    return fromData;

                if (TryField(root, name, out string? fromRoot))
                    return fromRoot;

                return null;
            }
            catch (JsonException)
            {
                return null;
            }
        }

        /// <summary>Application property as text, or null when it is missing.</summary>
        public string? Property(string? name)
        {
            if (name == null || !Properties.TryGetValue(name, out object? value) || value == null)
                return null;

            if (value is string text)
                return text;

            return Convert.ToString(value, CultureInfo.InvariantCulture);
        }

        /// <param name="unpacked">
        /// The body after gzip was removed, from <see cref="BodyDecoder.TryGunzip"/>. Null when the
        /// body is not gzip, and the bytes are used as they arrived.
        /// </param>
        public static SkimEvent From(string jump, string partitionId, EventData data, byte[]? unpacked = null)
        {
            byte[] bytes = unpacked ?? (data.EventBody == null ? Array.Empty<byte>() : data.EventBody.ToArray());
            string? body = null;
            string encoding = "base64";
            if (TryGetText(bytes, out string? text))
            {
                body = text;
                encoding = "utf8";
            }

            return new SkimEvent
            {
                Jump = jump,
                PartitionId = partitionId,
                SequenceNumber = data.SequenceNumber,
                Offset = data.OffsetString,
                EnqueuedTime = data.EnqueuedTime,
                PartitionKey = data.PartitionKey,
                ContentType = data.ContentType,
                MessageId = data.MessageId,
                CorrelationId = data.CorrelationId,
                Body = body,
                BodyBytes = bytes,
                BodyEncoding = encoding,
                BodyCompression = unpacked != null ? "gzip" : null,
                Properties = Copy(data.Properties),
                SystemProperties = Copy(data.SystemProperties),
            };
        }

        private static bool TryField(JsonElement obj, string name, out string? value)
        {
            value = null;
            if (obj.ValueKind != JsonValueKind.Object)
                return false;

            foreach (JsonProperty property in obj.EnumerateObject())
            {
                if (!property.Name.Equals(name, StringComparison.OrdinalIgnoreCase))
                    continue;

                value = property.Value.ValueKind == JsonValueKind.String
                    ? property.Value.GetString()
                    : property.Value.GetRawText();
                return true;
            }

            return false;
        }

        private static bool TryGetText(byte[] bytes, out string? text)
        {
            text = null;
            if (bytes.Length == 0)
            {
                text = "";
                return true;
            }

            try
            {
                string value = Utf8.GetString(bytes);
                if (value.IndexOf('\0') >= 0)
                    return false;

                text = value;
                return true;
            }
            catch (DecoderFallbackException)
            {
                return false;
            }
        }

        private static IReadOnlyDictionary<string, object> Copy(IEnumerable<KeyValuePair<string, object>> source)
        {
            var map = new Dictionary<string, object>(StringComparer.Ordinal);
            if (source == null)
                return map;

            foreach (KeyValuePair<string, object> pair in source)
                map[pair.Key] = pair.Value;

            return map;
        }
    }
}
