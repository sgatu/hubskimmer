using System;
using System.Collections.Generic;
using System.Text;

namespace HubSkimmer
{
    /// <summary>
    /// Which events inside a jump window are written.
    ///
    /// <see cref="BodyContainsAny"/> is the main filter. It searches the body bytes before the
    /// event is decoded, so dropped events cost almost nothing. A gzip body is unpacked first
    /// (see <see cref="BodyDecoder"/>), because compressed bytes can't contain readable text.
    /// <see cref="Keep"/> runs only on events that passed that search. It returns true
    /// today. Add conditions there when a plain text search is not enough.
    ///
    /// This does not move the start position. To skip time, set From in a [jump] section of settings.conf.
    /// The fields on <see cref="SkimEvent"/> are the surface for <see cref="Keep"/>:
    /// Jump, PartitionId, SequenceNumber, Offset, EnqueuedTime, PartitionKey,
    /// ContentType, MessageId, CorrelationId, Body, BodyBytes, BodyEncoding, BodyCompression,
    /// Property(name), Properties, SystemProperties, DataField(name).
    /// Body and BodyBytes are the unpacked text and bytes when the event arrived gzip-compressed.
    /// </summary>
    internal static class Filters
    {
        /// <summary>
        /// Keep an event when its body contains at least one of these values. A gzip body is
        /// searched after it is unpacked.
        /// Each value matches as written, in upper case, or in lower case. Mixed case is not tried.
        /// It is a plain substring search over the whole body, not a field match.
        /// Leave the list empty to keep every event.
        /// Set it with <c>BodyContainsAny</c> in settings.conf (comma-separated, key can repeat).
        /// </summary>
        public static string[] BodyContainsAny { get; private set; } = Array.Empty<string>();

        private static byte[][] BodyNeedles = Array.Empty<byte[]>();

        /// <summary>Sets <see cref="BodyContainsAny"/>. Call once before any partition is read.</summary>
        public static void Configure(string[]? bodyContainsAny)
        {
            BodyContainsAny = bodyContainsAny ?? Array.Empty<string>();
            BodyNeedles = BuildNeedles(BodyContainsAny);
        }

        internal static bool PassesBodyText(ReadOnlySpan<byte> body)
        {
            byte[][] needles = BodyNeedles;
            if (needles.Length == 0)
                return true;

            foreach (byte[] needle in needles)
            {
                if (body.IndexOf(needle) >= 0)
                    return true;
            }

            return false;
        }

        public static bool Keep(SkimEvent ev)
        {
            return true;
        }

        private static byte[][] BuildNeedles(string[] texts)
        {
            var result = new List<byte[]>();
            foreach (string text in texts)
            {
                if (string.IsNullOrEmpty(text))
                    continue;

                foreach (string form in new[] { text, text.ToUpperInvariant(), text.ToLowerInvariant() })
                {
                    byte[] bytes = Encoding.UTF8.GetBytes(form);
                    if (!result.Exists(existing => existing.AsSpan().SequenceEqual(bytes)))
                        result.Add(bytes);
                }
            }

            return result.ToArray();
        }
    }
}
