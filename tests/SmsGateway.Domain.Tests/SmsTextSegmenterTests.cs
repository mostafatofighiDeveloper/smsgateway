using SmsGateway.Domain;

namespace SmsGateway.Domain.Tests;

public class SmsTextSegmenterTests
{
    private static readonly byte[] Identity = new byte[32];

    [Fact]
    public void GsmBoundariesAndConcatenationMetadata()
    {
        var single = SmsTextSegmenter.Segment(new string('A', 160), Identity);
        Assert.Single(single);
        Assert.Equal(0, single[0].Encoding);
        Assert.Equal(140, Convert.FromHexString(single[0].Payload).Length);
        Assert.Null(single[0].ConcatReference);
        var multi = SmsTextSegmenter.Segment(new string('A', 161), Identity);
        Assert.Equal(2, multi.Count);
        Assert.All(multi, p => Assert.Equal(2, p.ConcatTotal));
        Assert.Equal(1, multi[0].ConcatIndex);
        Assert.Equal(2, multi[1].ConcatIndex);
        Assert.Equal(new byte[] { 6, 8, 4, 0, 0, 2, 1 }, Convert.FromHexString(multi[0].Payload)[..7]);
        Assert.Equal(140, Convert.FromHexString(multi[0].Payload).Length);
        var another = new byte[32]; another[1] = 1;
        Assert.NotEqual(multi[0].ConcatReference, SmsTextSegmenter.Segment(new string('A', 161), another)[0].ConcatReference);
    }

    [Fact]
    public void ExtensionPairStaysInOnePart()
    {
        Assert.Equal("7F", SmsTextSegmenter.Segment("à", Identity)[0].Payload);
        Assert.Equal("9B32", SmsTextSegmenter.Segment("€", Identity)[0].Payload);
        var parts = SmsTextSegmenter.Segment(new string('A', 151) + "^" + new string('B', 8), Identity);
        Assert.Equal(2, parts.Count);
        Assert.Equal(140, Convert.FromHexString(parts[0].Payload).Length);
    }

    [Fact]
    public void Ucs2BoundariesAndUnsupportedScalar()
    {
        var single = SmsTextSegmenter.Segment(new string('ش', 70), Identity);
        Assert.Single(single);
        Assert.Equal(8, single[0].Encoding);
        Assert.Equal(140, Convert.FromHexString(single[0].Payload).Length);
        var multi = SmsTextSegmenter.Segment(new string('ش', 71), Identity);
        Assert.Equal(2, multi.Count);
        Assert.Equal(139, Convert.FromHexString(multi[0].Payload).Length);
        Assert.Throws<ArgumentException>(() => SmsTextSegmenter.Segment("😀", Identity));
    }
}
