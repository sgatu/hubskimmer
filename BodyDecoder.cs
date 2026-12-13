using System;
using System.Buffers;
using System.IO;
using System.IO.Compression;
using System.Runtime.InteropServices;

namespace HubSkimmer
{
    /// <summary>
    /// Unpacks event bodies that producers send gzip-compressed (content type
    /// <c>application/json; gzip</c>, base64 starting <c>H4sI</c>).
    /// A compressed body can't match a text search, so the body filter, Filters.Keep and the
    /// jsonl line all work on the unpacked bytes. Detection is by the gzip header bytes, not the
    /// content type, so a gzip body with a missing or different content type is still unpacked.
    /// </summary>
    internal static class BodyDecoder
    {
        /// <summary>
        /// Unpacking stops here. Event Hubs caps an event at about 1 MB, so a body that expands past
        /// this is a decompression bomb or corrupt. It is then left as it arrived.
        /// </summary>
        private const long MaxUnpackedBytes = 64L * 1024 * 1024;

        /// <summary>
        /// Smallest valid gzip stream: 10 header bytes, an empty deflate block, 8 trailer bytes.
        /// Anything shorter that merely starts like gzip is not gzip.
        /// </summary>
        private const int MinGzipBytes = 18;

        /// <summary>True when the bytes start with the gzip header (1F 8B, deflate) and could be a whole stream.</summary>
        public static bool IsGzip(ReadOnlySpan<byte> bytes)
        {
            return bytes.Length >= MinGzipBytes && bytes[0] == 0x1F && bytes[1] == 0x8B && bytes[2] == 0x08;
        }

        /// <summary>
        /// Returns the unpacked bytes, or null when the body is not gzip or can't be unpacked
        /// (corrupt, or over <see cref="MaxUnpackedBytes"/>). Null means "use the body as it is".
        /// </summary>
        public static byte[]? TryGunzip(ReadOnlyMemory<byte> raw)
        {
            if (!IsGzip(raw.Span))
                return null;

            byte[] buffer = ArrayPool<byte>.Shared.Rent(16 * 1024);
            try
            {
                using Stream input = OpenRead(raw);
                using var gzip = new GZipStream(input, CompressionMode.Decompress);
                using var output = new MemoryStream();
                long total = 0;
                int read;
                while ((read = gzip.Read(buffer, 0, buffer.Length)) > 0)
                {
                    total += read;
                    if (total > MaxUnpackedBytes)
                        return null;

                    output.Write(buffer, 0, read);
                }

                return output.ToArray();
            }
            catch (Exception ex) when (ex is InvalidDataException || ex is IOException)
            {
                return null;
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        private static Stream OpenRead(ReadOnlyMemory<byte> raw)
        {
            // Read straight from the SDK's buffer when it is an array. That avoids a copy per event.
            if (MemoryMarshal.TryGetArray(raw, out ArraySegment<byte> segment) && segment.Array != null)
                return new MemoryStream(segment.Array, segment.Offset, segment.Count, writable: false);

            return new MemoryStream(raw.ToArray(), writable: false);
        }

        internal static void SelfCheck()
        {
            byte[] plain = System.Text.Encoding.UTF8.GetBytes("{\"a\":\"hello gzip\"}");
            byte[] packed;
            using (var buffer = new MemoryStream())
            {
                using (var gzip = new GZipStream(buffer, CompressionLevel.Optimal, leaveOpen: true))
                    gzip.Write(plain, 0, plain.Length);
                packed = buffer.ToArray();
            }

            byte[]? unpacked = TryGunzip(packed);
            if (unpacked == null || !unpacked.AsSpan().SequenceEqual(plain))
                throw new InvalidOperationException("gzip self-check failed: round trip.");
            if (TryGunzip(plain) != null)
                throw new InvalidOperationException("gzip self-check failed: plain bytes were treated as gzip.");

            // A valid header followed by a reserved deflate block type (0xFF). This must be rejected.
            var corrupt = new byte[24];
            corrupt[0] = 0x1F;
            corrupt[1] = 0x8B;
            corrupt[2] = 0x08;
            for (int i = 10; i < corrupt.Length; i++)
                corrupt[i] = 0xFF;
            if (TryGunzip(corrupt) != null)
                throw new InvalidOperationException("gzip self-check failed: corrupt gzip was accepted.");

            // A cut-off header must not read as an empty body.
            if (TryGunzip(new byte[] { 0x1F, 0x8B, 0x08, 0x00, 0xFF, 0xFF, 0xFF }) != null)
                throw new InvalidOperationException("gzip self-check failed: truncated gzip was accepted.");
        }
    }
}
