using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

var stream = Environment.GetEnvironmentVariable("TX02_STREAM") ?? throw new Exception("TX02_STREAM is required.");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER") ?? throw new Exception("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD") ?? throw new Exception("TX02_RABBIT_PASSWORD is required.");
var managementUrl = Environment.GetEnvironmentVariable("TX02_MANAGEMENT_URL") ?? throw new Exception("TX02_MANAGEMENT_URL is required.");
var producerName = "race-" + Guid.NewGuid().ToString("N");
using var http = new HttpClient();
http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.ASCII.GetBytes(user + ":" + password)));
async Task<int> CountAsync()
{
    using var body = JsonDocument.Parse(await http.GetStringAsync(managementUrl.TrimEnd('/') + "/api/queues/%2F/" + stream));
    return body.RootElement.GetProperty("messages").GetInt32();
}
var before = await CountAsync();
var systemA = await StreamSystem.Create(new StreamSystemConfig { UserName = user, Password = password });
var systemB = await StreamSystem.Create(new StreamSystemConfig { UserName = user, Password = password });
try
{
    var ackA = new TaskCompletionSource<MessagesConfirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
    var ackB = new TaskCompletionSource<MessagesConfirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
    var a = await DeduplicatingProducer.Create(new DeduplicatingProducerConfig(systemA, stream, producerName)
    {
        ConfirmationHandler = r => { ackA.TrySetResult(r); return Task.CompletedTask; }
    });
    var b = await DeduplicatingProducer.Create(new DeduplicatingProducerConfig(systemB, stream, producerName)
    {
        ConfirmationHandler = r => { ackB.TrySetResult(r); return Task.CompletedTask; }
    });
    try
    {
        await b.Send(2, new Message(Encoding.UTF8.GetBytes("later-id")));
        Console.WriteLine($"B { (await ackB.Task.WaitAsync(TimeSpan.FromSeconds(15))).Status }");
        await a.Send(1, new Message(Encoding.UTF8.GetBytes("earlier-id")));
        Console.WriteLine($"A { (await ackA.Task.WaitAsync(TimeSpan.FromSeconds(15))).Status }");
        Console.WriteLine($"LAST {await a.GetLastPublishedId()}");
    }
    finally { await a.Close(); await b.Close(); }
}
finally { await systemA.Close(); await systemB.Close(); }
Console.WriteLine($"COUNTS {before}/{await CountAsync()}");
