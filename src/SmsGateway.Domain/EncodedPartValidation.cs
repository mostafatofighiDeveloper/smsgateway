namespace SmsGateway.Domain;

public static class EncodedPartValidation
{
    public static bool IsValid(short encoding, ReadOnlySpan<byte> payload)
    {
        if (payload.Length is < 1 or > 140) return false;
        if (encoding == 0) return true; // GSM-7 packing and UDH are provider-profile responsibilities.
        if (encoding != 8 || payload.Length % 2 != 0) return false;
        for (var index = 0; index < payload.Length; index += 2)
        {
            var codeUnit = (payload[index] << 8) | payload[index + 1];
            if (codeUnit is >= 0xD800 and <= 0xDFFF) return false; // UCS-2 cannot represent surrogate pairs.
        }
        return true;
    }
}
