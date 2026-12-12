using SmsGateway.Application;

public class RouteSelectionTests
{
    [Fact]
    public void ExcludesUnavailableAndOrdersByPriorityCostCapacityThenId()
    {
        RouteCandidate[] routes = [
            new(1,0,0,0), new(2,2,0,100), new(3,1,1,1),
            new(4,1,1,2), new(5,1,2,90), new(6,1,1,2)
        ];
        Assert.Equal(new long[] {4,6,3,5,2}, RouteSelection.Rank(routes.Reverse()).Select(r => r.AccountId));
    }
}
