using System.Buffers.Binary;

// Reader for the Osiris segment format used by the local RabbitMQ development fixture.
internal sealed record StreamSegmentMeasurement(int Segments, long SegmentHeaders, long UserBytes,
    long TrackingTrailers, long TrackingDelta, long TrackingSnapshot, long IndexBytes)
{
    public long LogBytes => SegmentHeaders + UserBytes + TrackingTrailers + TrackingDelta + TrackingSnapshot;
    public long TotalBytes => LogBytes + IndexBytes;

    public static StreamSegmentMeasurement Read(string directory)
    {
        const int fileHeaderSize = 8;
        const int chunkHeaderSize = 48;
        var files = Directory.GetFiles(directory, "*.segment").Order(StringComparer.Ordinal).ToArray();
        if (files.Length == 0)
            throw new InvalidDataException("The selected fixture has no Osiris segments.");

        long user = 0, trailer = 0, delta = 0, snapshot = 0;
        var header = new byte[chunkHeaderSize];
        foreach (var path in files)
        {
            using var file = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            var measuredLength = file.Length;
            file.ReadExactly(header.AsSpan(0, fileHeaderSize));
            if (!header.AsSpan(0, 4).SequenceEqual("OSIL"u8))
                throw new InvalidDataException("Unexpected Osiris log header.");
            while (file.Position < measuredLength)
            {
                file.ReadExactly(header);
                var dataSize = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(36, 4));
                var trailerSize = BinaryPrimitives.ReadUInt32BigEndian(header.AsSpan(40, 4));
                var chunkBytes = chunkHeaderSize + (long)dataSize + header[44];
                if (header[0] >> 4 != 5 || file.Position + dataSize + trailerSize + header[44] > measuredLength)
                    throw new InvalidDataException("Invalid or changing Osiris chunk in the fixture.");
                switch (header[1])
                {
                    case 0:
                        user += chunkBytes;
                        trailer += trailerSize;
                        break;
                    case 1:
                        delta += chunkBytes + trailerSize;
                        break;
                    case 2:
                        snapshot += chunkBytes + trailerSize;
                        break;
                    default:
                        throw new InvalidDataException("Unknown Osiris chunk type.");
                }
                file.Position += dataSize + trailerSize + header[44];
            }
        }
        var index = Directory.EnumerateFiles(directory, "*.index").Sum(path => new FileInfo(path).Length);
        return new StreamSegmentMeasurement(files.Length, files.Length * fileHeaderSize, user, trailer, delta, snapshot, index);
    }
}
