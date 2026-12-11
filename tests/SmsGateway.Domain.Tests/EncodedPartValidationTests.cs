using SmsGateway.Domain;

namespace SmsGateway.Domain.Tests;

public class EncodedPartValidationTests
{
    [Theory]
    [InlineData("0041", true)]
    [InlineData("D7FF", true)]
    [InlineData("D800", false)]
    [InlineData("DC00", false)]
    public void Ucs2RequiresCompleteNonSurrogateCodeUnits(string hex, bool valid)
    {
        Assert.Equal(valid, EncodedPartValidation.IsValid(8, Convert.FromHexString(hex)));
    }

    [Fact]
    public void RejectsUnsupportedEncodingAndOversizedParts()
    {
        Assert.False(EncodedPartValidation.IsValid(1, [0x41]));
        Assert.False(EncodedPartValidation.IsValid(0, new byte[141]));
        Assert.False(EncodedPartValidation.IsValid(8, []));
        Assert.False(EncodedPartValidation.IsValid(8, [0x00, 0x41, 0x00]));
    }
}
