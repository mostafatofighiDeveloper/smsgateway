using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

var stream = Environment.GetEnvironmentVariable("TX02_STREAM") ?? throw new Exception("TX02_STREAM is required.");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER") ?? throw new Exception("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD") ?? throw new Exception("TX02_RABBIT_PASSWORD is required.");
var managementUrl = Environment.GetEnvironmentVariable("TX02_MANAGEMENT_URL") ?? throw new Exception("TX02_MANAGEMENT_URL is required.");
var producerName = "cut-" + Guid.NewGuid().ToString("N");
var clientName = "tx02-cut-" + Guid.NewGuid().ToString("N");
using var http = new HttpClient();
http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.ASCII.GetBytes(user + ":" + password)));
async Task<int> CountAsync()
{
    using var body = JsonDocument.Parse(await http.GetStringAsync(managementUrl.TrimEnd('/') + "/api/queues/%2F/" + stream));
    return body.RootElement.GetProperty("messages").GetInt32();
}
var before = await CountAsync();
var system = await StreamSystem.Create(new StreamSystemConfig { UserName = user, Password = password });
try
{
    var config = new DeduplicatingProducerConfig(system, stream, producerName)
    {
        ClientProvidedName = clientName,
        ConfirmationHandler = r => { Console.WriteLine($"CALLBACK {r.Status} ID {r.PublishingId}"); return Task.CompletedTask; }
    };
    var producer = await DeduplicatingProducer.Create(config);
    try
    {
        await producer.Send(1, new Message(Encoding.UTF8.GetBytes("tx02-real-cut")));
        await Task.Delay(3000);
        using var connections = JsonDocument.Parse(await http.GetStringAsync(managementUrl.TrimEnd('/') + "/api/stream/connections"));
        string? target = null;
        foreach (var item in connections.RootElement.EnumerateArray())
        {
            if (item.GetProperty("client_properties").TryGetProperty("connection_name", out var name) && name.GetString() == clientName)
                target = item.GetProperty("name").GetString();
        }
        if (target is null) throw new Exception("Named TCP connection not found.");
        using var response = await http.DeleteAsync(managementUrl.TrimEnd('/') + "/api/stream/connections/%2F/" + Uri.EscapeDataString(target));
        Console.WriteLine($"CLOSE HTTP {(int)response.StatusCode}");
        if (!response.IsSuccessStatusCode) throw new Exception("Connection close failed.");
        await Task.Delay(1500);
    }
    finally { await producer.Close(); }
}
finally { await system.Close(); }
var afterCut = await CountAsync();
Console.WriteLine($"COUNTS {before}/{afterCut}");
var replaySystem = await StreamSystem.Create(new StreamSystemConfig { UserName = user, Password = password });
try
{
    var receipt = new TaskCompletionSource<MessagesConfirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
    var replay = await DeduplicatingProducer.Create(new DeduplicatingProducerConfig(replaySystem, stream, producerName)
    {
        ConfirmationHandler = r => { if (r.PublishingId == 1) receipt.TrySetResult(r); return Task.CompletedTask; }
    });
    try
    {
        await replay.Send(1, new Message(Encoding.UTF8.GetBytes("tx02-real-cut")));
        var result = await receipt.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Console.WriteLine($"REPLAY {result.Status}");
    }
    finally { await replay.Close(); }
}
finally { await replaySystem.Close(); }
var afterReplay = await CountAsync();
Console.WriteLine($"COUNTS {before}/{afterCut}/{afterReplay}");
if (afterReplay != before + 1) throw new Exception("Expected exactly one append.");
