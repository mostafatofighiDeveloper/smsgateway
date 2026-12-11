using System.Security.Cryptography;
using System.Text;

namespace SmsGateway.Domain;

public sealed record SmsEncodedPart(short Encoding, string Payload, int? ConcatReference, int? ConcatTotal, int? ConcatIndex);

public static class SmsTextSegmenter
{
    private const string Basic = "@£$¥èéùìòÇ\nØø\rÅåΔ_ΦΓΛΩΠΨΣΘΞ\u001bÆæßÉ !\"#¤%&'()*+,-./0123456789:;<=>?¡ABCDEFGHIJKLMNOPQRSTUVWXYZÄÖÑÜ§¿abcdefghijklmnopqrstuvwxyzäöñüà";
    private const string Extended = "^{}\\[~]|€";
    private static readonly byte[] ExtensionCodes = [20, 40, 41, 47, 60, 61, 62, 64, 101];

    public static IReadOnlyList<SmsEncodedPart> Segment(string text, ReadOnlySpan<byte> stableIdentity)
    {
        if (string.IsNullOrEmpty(text) || stableIdentity.Length != 32 || text.Length > 16_000)
            throw new ArgumentException("Nonempty bounded text and a stable request hash are required.");
        if (text.Any(c => char.IsSurrogate(c) || (char.IsControl(c) && c is not ('\n' or '\r'))))
            throw new ArgumentException("UCS-2 cannot encode surrogate or unsupported control characters.");
        var units = new List<byte[]>(text.Length);
        var gsm = true;
        foreach (var character in text)
        {
            var basic = Basic.IndexOf(character);
            if (basic >= 0 && basic != 27) { units.Add([(byte)basic]); continue; }
            var extension = Extended.IndexOf(character);
            if (extension >= 0) { units.Add([27, ExtensionCodes[extension]]); continue; }
            gsm = false;
            break;
        }
        var reference = (stableIdentity[0] << 8) | stableIdentity[1];
        if (gsm)
        {
            var count = units.Sum(unit => unit.Length);
            if (count <= 160) return [new(0, Convert.ToHexString(Pack(units.SelectMany(x => x).ToArray(), [])), null, null, null)];
            var groups = Split(units, 152);
            if (groups.Count > 255) throw new ArgumentException("Too many SMS parts.");
            return groups.Select((group, index) => new SmsEncodedPart(0,
                Convert.ToHexString(Pack(group, Header(reference, groups.Count, index + 1))), reference, groups.Count, index + 1)).ToArray();
        }
        if (text.Length <= 70) return [new(8, Convert.ToHexString(Encoding.BigEndianUnicode.GetBytes(text)), null, null, null)];
        var pieces = text.Chunk(66).ToArray();
        if (pieces.Length > 255) throw new ArgumentException("Too many SMS parts.");
        return pieces.Select((piece, index) => new SmsEncodedPart(8,
            Convert.ToHexString([.. Header(reference, pieces.Length, index + 1), .. Encoding.BigEndianUnicode.GetBytes(piece)]),
            reference, pieces.Length, index + 1)).ToArray();
    }

    private static List<byte[]> Split(List<byte[]> units, int capacity)
    {
        var groups = new List<byte[]>();
        var current = new List<byte>();
        foreach (var unit in units)
        {
            if (current.Count + unit.Length > capacity) { groups.Add(current.ToArray()); current.Clear(); }
            current.AddRange(unit);
        }
        if (current.Count != 0) groups.Add(current.ToArray());
        return groups;
    }

    private static byte[] Header(int reference, int total, int index) =>
        [6, 8, 4, (byte)(reference >> 8), (byte)reference, (byte)total, (byte)index];

    private static byte[] Pack(byte[] septets, byte[] header)
    {
        var start = header.Length * 8;
        var data = new byte[(start + septets.Length * 7 + 7) / 8];
        header.CopyTo(data, 0);
        for (var index = 0; index < septets.Length; index++)
        {
            var offset = start + index * 7;
            data[offset / 8] |= (byte)(septets[index] << (offset % 8));
            if (offset % 8 > 1) data[offset / 8 + 1] |= (byte)(septets[index] >> (8 - offset % 8));
        }
        return data;
    }
}
