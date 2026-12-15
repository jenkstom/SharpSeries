#if !NET
// .NET Standard 2.0 lacks APIs this library uses on .NET 8+. These internal shims supply
// them (C# 14 extension members) so the source stays the same on every target.

using System.Buffers.Binary;
using System.Data.Common;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;

namespace System
{
    internal readonly struct Index : IEquatable<Index>
    {
        private readonly int _value;
        public Index(int value, bool fromEnd = false)
        {
            if (value < 0) throw new ArgumentOutOfRangeException(nameof(value));
            _value = fromEnd ? ~value : value;
        }
        private Index(int value) => _value = value;
        public static Index Start => new(0);
        public static Index End => new(~0);
        public static Index FromStart(int value) => new(value, false);
        public static Index FromEnd(int value) => new(value, true);
        public int Value => _value < 0 ? ~_value : _value;
        public bool IsFromEnd => _value < 0;
        public int GetOffset(int length) => _value < 0 ? length + _value + 1 : _value;
        public bool Equals(Index other) => _value == other._value;
        public override bool Equals(object? obj) => obj is Index i && Equals(i);
        public override int GetHashCode() => _value;
        public static implicit operator Index(int value) => FromStart(value);
    }

    internal readonly struct Range : IEquatable<Range>
    {
        public Index Start { get; }
        public Index End { get; }
        public Range(Index start, Index end) { Start = start; End = end; }
        public static Range StartAt(Index start) => new(start, Index.End);
        public static Range EndAt(Index end) => new(Index.Start, end);
        public static Range All => new(Index.Start, Index.End);
        public (int Offset, int Length) GetOffsetAndLength(int length)
        {
            int start = Start.GetOffset(length), end = End.GetOffset(length);
            if ((uint)end > (uint)length || (uint)start > (uint)end) throw new ArgumentOutOfRangeException(nameof(length));
            return (start, end - start);
        }
        public bool Equals(Range other) => Start.Equals(other.Start) && End.Equals(other.End);
        public override bool Equals(object? obj) => obj is Range r && Equals(r);
        public override int GetHashCode() => Start.GetHashCode() * 31 + End.GetHashCode();
    }
}

namespace System.Runtime.CompilerServices
{
    internal static class RuntimeHelpersShim
    {
        extension(RuntimeHelpers)
        {
            public static T[] GetSubArray<T>(T[] array, Range range)
            {
                var (offset, length) = range.GetOffsetAndLength(array.Length);
                var result = new T[length];
                Array.Copy(array, offset, result, 0, length);
                return result;
            }
        }
    }
}

namespace System.Collections.Generic
{
    internal sealed class ReferenceEqualityComparer : IEqualityComparer<object?>, System.Collections.IEqualityComparer
    {
        public static ReferenceEqualityComparer Instance { get; } = new();
        public new bool Equals(object? x, object? y) => ReferenceEquals(x, y);
        public int GetHashCode(object? obj) => RuntimeHelpers.GetHashCode(obj!);
    }
}

namespace SharpSeries.Polyfills
{
    internal static class Shims
    {
        extension(ArgumentNullException)
        {
            public static void ThrowIfNull([System.Diagnostics.CodeAnalysis.NotNull] object? argument, [CallerArgumentExpression(nameof(argument))] string? paramName = null)
            {
                if (argument is null) throw new ArgumentNullException(paramName);
            }
        }

        extension(ArgumentException)
        {
            public static void ThrowIfNullOrEmpty([System.Diagnostics.CodeAnalysis.NotNull] string? argument, [CallerArgumentExpression(nameof(argument))] string? paramName = null)
            {
                if (argument is null) throw new ArgumentNullException(paramName);
                if (argument.Length == 0) throw new ArgumentException("The value cannot be an empty string.", paramName);
            }

            public static void ThrowIfNullOrWhiteSpace([System.Diagnostics.CodeAnalysis.NotNull] string? argument, [CallerArgumentExpression(nameof(argument))] string? paramName = null)
            {
                if (argument is null) throw new ArgumentNullException(paramName);
                if (string.IsNullOrWhiteSpace(argument)) throw new ArgumentException("The value cannot be an empty string or composed entirely of whitespace.", paramName);
            }
        }

        extension(ArgumentOutOfRangeException)
        {
            public static void ThrowIfNegative(long value, [CallerArgumentExpression(nameof(value))] string? paramName = null)
            {
                if (value < 0) throw new ArgumentOutOfRangeException(paramName, value, "The value must be non-negative.");
            }

            public static void ThrowIfNegativeOrZero(long value, [CallerArgumentExpression(nameof(value))] string? paramName = null)
            {
                if (value <= 0) throw new ArgumentOutOfRangeException(paramName, value, "The value must be positive.");
            }

            public static void ThrowIfGreaterThan(long value, long other, [CallerArgumentExpression(nameof(value))] string? paramName = null)
            {
                if (value > other) throw new ArgumentOutOfRangeException(paramName, value, $"The value must be at most {other}.");
            }

            public static void ThrowIfLessThan(long value, long other, [CallerArgumentExpression(nameof(value))] string? paramName = null)
            {
                if (value < other) throw new ArgumentOutOfRangeException(paramName, value, $"The value must be at least {other}.");
            }
        }

        extension(ObjectDisposedException)
        {
            public static void ThrowIf([System.Diagnostics.CodeAnalysis.DoesNotReturnIf(true)] bool condition, object instance)
            {
                if (condition) throw new ObjectDisposedException(instance?.GetType().FullName);
            }
        }

        extension(Math)
        {
            public static int Clamp(int value, int min, int max) => value < min ? min : value > max ? max : value;
            public static long Clamp(long value, long min, long max) => value < min ? min : value > max ? max : value;
            public static double Clamp(double value, double min, double max) => value < min ? min : value > max ? max : value;
        }

        extension(Convert)
        {
            public static string ToHexString(byte[] bytes) => ToHex(bytes);
            public static string ToHexString(ReadOnlySpan<byte> bytes) => ToHex(bytes);
            public static string ToHexString(byte[] bytes, int offset, int length) => ToHex(bytes.AsSpan(offset, length));

            public static byte[] FromHexString(string s)
            {
                if (s.Length % 2 != 0) throw new FormatException("The hex string has an odd number of digits.");
                var result = new byte[s.Length / 2];
                for (int i = 0; i < result.Length; i++)
                    result[i] = byte.Parse(s.Substring(i * 2, 2), System.Globalization.NumberStyles.HexNumber, System.Globalization.CultureInfo.InvariantCulture);
                return result;
            }
        }

        private static string ToHex(ReadOnlySpan<byte> bytes)
        {
            const string digits = "0123456789ABCDEF";
            var chars = new char[bytes.Length * 2];
            for (int i = 0; i < bytes.Length; i++)
            {
                chars[i * 2] = digits[bytes[i] >> 4];
                chars[i * 2 + 1] = digits[bytes[i] & 0xF];
            }
            return new string(chars);
        }

        extension(char)
        {
            public static bool IsAsciiDigit(char c) => c is >= '0' and <= '9';
            public static bool IsAsciiLetter(char c) => c is >= 'A' and <= 'Z' or >= 'a' and <= 'z';
            public static bool IsAsciiLetterOrDigit(char c) => c is >= '0' and <= '9' or >= 'A' and <= 'Z' or >= 'a' and <= 'z';
            public static bool IsAsciiHexDigit(char c) => c is >= '0' and <= '9' or >= 'A' and <= 'F' or >= 'a' and <= 'f';
        }

        extension(float)
        {
            public static bool IsFinite(float f) => !float.IsNaN(f) && !float.IsInfinity(f);
        }

        extension(double)
        {
            public static bool IsFinite(double d) => !double.IsNaN(d) && !double.IsInfinity(d);
        }

        extension(Array)
        {
            public static int MaxLength => 0x7FFFFFC7;
        }

        extension(ValueTask)
        {
            public static ValueTask CompletedTask => default;
        }

        extension(BinaryPrimitives)
        {
            public static float ReadSingleBigEndian(ReadOnlySpan<byte> source)
                => BitConverter.ToSingle(BitConverter.GetBytes(BinaryPrimitives.ReadInt32BigEndian(source)), 0);

            public static double ReadDoubleBigEndian(ReadOnlySpan<byte> source)
                => BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64BigEndian(source));

            public static void WriteSingleBigEndian(Span<byte> destination, float value)
                => BinaryPrimitives.WriteInt32BigEndian(destination, BitConverter.ToInt32(BitConverter.GetBytes(value), 0));

            public static void WriteDoubleBigEndian(Span<byte> destination, double value)
                => BinaryPrimitives.WriteInt64BigEndian(destination, BitConverter.DoubleToInt64Bits(value));
        }

        extension(SHA1)
        {
            public static byte[] HashData(byte[] source) { using var h = SHA1.Create(); return h.ComputeHash(source); }
            public static byte[] HashData(ReadOnlySpan<byte> source) => SHA1.HashData(source.ToArray());
        }

    }

    internal static class SHA256Shim
    {
        extension(SHA256)
        {
            public static byte[] HashData(byte[] source) { using var h = SHA256.Create(); return h.ComputeHash(source); }
            public static byte[] HashData(ReadOnlySpan<byte> source) => SHA256.HashData(source.ToArray());
        }

    }

    internal static class SHA512Shim
    {
        extension(SHA512)
        {
            public static byte[] HashData(byte[] source) { using var h = SHA512.Create(); return h.ComputeHash(source); }
            public static byte[] HashData(ReadOnlySpan<byte> source) => SHA512.HashData(source.ToArray());
        }

    }

    internal static class MoreShims
    {
        extension(RandomNumberGenerator)
        {
            public static void Fill(Span<byte> data)
            {
                var bytes = new byte[data.Length];
                using (var rng = RandomNumberGenerator.Create()) rng.GetBytes(bytes);
                bytes.CopyTo(data);
            }
        }

        extension(Rfc2898DeriveBytes)
        {
            // PBKDF2 (RFC 8018) with an HMAC of the named hash; .NET Standard 2.0's
            // Rfc2898DeriveBytes only offers HMAC-SHA-1.
            public static byte[] Pbkdf2(byte[] password, byte[] salt, int iterations, HashAlgorithmName hashAlgorithm, int outputLength)
            {
                using HMAC hmac = hashAlgorithm.Name switch
                {
                    "SHA1" => new HMACSHA1(password),
                    "SHA256" => new HMACSHA256(password),
                    "SHA384" => new HMACSHA384(password),
                    "SHA512" => new HMACSHA512(password),
                    _ => throw new CryptographicException($"Unsupported hash algorithm {hashAlgorithm.Name}."),
                };
                var result = new byte[outputLength];
                var block = new byte[salt.Length + 4];
                Buffer.BlockCopy(salt, 0, block, 0, salt.Length);
                int done = 0;
                for (int blockIndex = 1; done < outputLength; blockIndex++)
                {
                    BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(salt.Length), blockIndex);
                    byte[] u = hmac.ComputeHash(block);
                    byte[] t = (byte[])u.Clone();
                    for (int i = 1; i < iterations; i++)
                    {
                        u = hmac.ComputeHash(u);
                        for (int j = 0; j < t.Length; j++) t[j] ^= u[j];
                    }
                    int take = Math.Min(t.Length, outputLength - done);
                    Buffer.BlockCopy(t, 0, result, done, take);
                    done += take;
                }
                return result;
            }
        }

        extension(BitConverter)
        {
            public static int ToInt32(ReadOnlySpan<byte> value) => System.Runtime.InteropServices.MemoryMarshal.Read<int>(value);
            public static long ToInt64(ReadOnlySpan<byte> value) => System.Runtime.InteropServices.MemoryMarshal.Read<long>(value);
        }

        extension(BigInteger value)
        {
            public byte[] ToByteArray(bool isUnsigned, bool isBigEndian)
            {
                byte[] bytes = value.ToByteArray(); // little-endian two's complement
                if (isUnsigned)
                {
                    if (value.Sign < 0) throw new OverflowException("A negative value cannot be written unsigned.");
                    if (bytes.Length > 1 && bytes[bytes.Length - 1] == 0) Array.Resize(ref bytes, bytes.Length - 1);
                }
                if (isBigEndian) Array.Reverse(bytes);
                return bytes;
            }

            public long GetBitLength()
            {
                // The shortest two's-complement length, without the sign bit, as on .NET 5+.
                var v = value.Sign < 0 ? -(value + 1) : value;
                long bits = 0;
                while (!v.IsZero) { v >>= 1; bits++; }
                return bits;
            }
        }

        extension(string s)
        {
            public bool Contains(char c) => s.IndexOf(c) >= 0;
            public bool StartsWith(char c) => s.Length > 0 && s[0] == c;
            public bool EndsWith(char c) => s.Length > 0 && s[s.Length - 1] == c;
            public string[] Split(char separator, StringSplitOptions options) => s.Split(new[] { separator }, options);
            public string[] Split(char separator, int count, StringSplitOptions options = StringSplitOptions.None) => s.Split(new[] { separator }, count, options);
            public string Replace(string oldValue, string? newValue, StringComparison comparison)
            {
                if (comparison == StringComparison.Ordinal) return s.Replace(oldValue, newValue);
                var sb = new System.Text.StringBuilder();
                int at = 0, found;
                while ((found = s.IndexOf(oldValue, at, comparison)) >= 0)
                {
                    sb.Append(s, at, found - at).Append(newValue);
                    at = found + oldValue.Length;
                }
                return sb.Append(s, at, s.Length - at).ToString();
            }
        }

        extension(System.Text.Encoding encoding)
        {
            public string GetString(ReadOnlySpan<byte> bytes) => encoding.GetString(bytes.ToArray());

            public int GetBytes(ReadOnlySpan<char> chars, Span<byte> bytes)
            {
                byte[] encoded = encoding.GetBytes(chars.ToArray());
                encoded.CopyTo(bytes);
                return encoded.Length;
            }

            public int GetByteCount(ReadOnlySpan<char> chars) => encoding.GetByteCount(chars.ToArray());
        }

        extension(Stream stream)
        {
            public void Write(ReadOnlySpan<byte> buffer)
            {
                byte[] bytes = buffer.ToArray();
                stream.Write(bytes, 0, bytes.Length);
            }

            public int Read(Span<byte> buffer)
            {
                byte[] bytes = new byte[buffer.Length];
                int n = stream.Read(bytes, 0, bytes.Length);
                bytes.AsSpan(0, n).CopyTo(buffer);
                return n;
            }

            public async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (System.Runtime.InteropServices.MemoryMarshal.TryGetArray(buffer, out ArraySegment<byte> segment))
                    await stream.WriteAsync(segment.Array!, segment.Offset, segment.Count, cancellationToken).ConfigureAwait(false);
                else
                {
                    byte[] bytes = buffer.ToArray();
                    await stream.WriteAsync(bytes, 0, bytes.Length, cancellationToken).ConfigureAwait(false);
                }
            }

            public async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                if (System.Runtime.InteropServices.MemoryMarshal.TryGetArray((ReadOnlyMemory<byte>)buffer, out ArraySegment<byte> segment))
                    return await stream.ReadAsync(segment.Array!, segment.Offset, segment.Count, cancellationToken).ConfigureAwait(false);
                byte[] bytes = new byte[buffer.Length];
                int n = await stream.ReadAsync(bytes, 0, bytes.Length, cancellationToken).ConfigureAwait(false);
                bytes.AsMemory(0, n).CopyTo(buffer);
                return n;
            }

            public Task CopyToAsync(Stream destination, CancellationToken cancellationToken) => stream.CopyToAsync(destination, 81920, cancellationToken);

        }

        public static ValueTask DisposeAsync(this Stream stream)
        {
            stream.Dispose();
            return default;
        }

        public static ValueTask DisposeAsync(this DbConnection connection)
        {
            connection.Dispose();
            return default;
        }

        public static ValueTask DisposeAsync(this DbCommand command)
        {
            command.Dispose();
            return default;
        }

        public static ValueTask DisposeAsync(this DbDataReader reader)
        {
            reader.Dispose();
            return default;
        }

        extension<TKey, TValue>(Dictionary<TKey, TValue> dictionary) where TKey : notnull
        {
            public bool TryAdd(TKey key, TValue value)
            {
                if (dictionary.ContainsKey(key)) return false;
                dictionary.Add(key, value);
                return true;
            }

            public TValue? GetValueOrDefault(TKey key) => dictionary.TryGetValue(key, out var v) ? v : default;

            public TValue GetValueOrDefault(TKey key, TValue defaultValue) => dictionary.TryGetValue(key, out var v) ? v : defaultValue;

            public bool Remove(TKey key, out TValue value)
            {
                if (dictionary.TryGetValue(key, out value!)) { dictionary.Remove(key); return true; }
                return false;
            }
        }

        extension<TKey, TValue>(System.Collections.Concurrent.ConcurrentDictionary<TKey, TValue> dictionary) where TKey : notnull
        {
            public bool TryRemove(KeyValuePair<TKey, TValue> item)
                => ((ICollection<KeyValuePair<TKey, TValue>>)dictionary).Remove(item);
        }

        public static void Deconstruct<TKey, TValue>(this KeyValuePair<TKey, TValue> pair, out TKey key, out TValue value)
        {
            key = pair.Key;
            value = pair.Value;
        }
    }
}
#endif
