namespace SmsGateway.Api;

internal sealed record TestLabSimulatorProfile(string Name, Uri Endpoint, int Tps, int Priority = 0, string Token = "");
