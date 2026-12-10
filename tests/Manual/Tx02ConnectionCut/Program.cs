using System.Buffers;
using System.Net;
using System.Text;
using RabbitMQ.Stream.Client;

const ulong eventId = 1;
const ulong markerId = 2;
const string producerName = "tx02-cut";
const string payload = "tx02-test-event";
const string marker = "tx02-end-of-test";
var endpoint = new IPEndPoint(IPAddress.Loopback, 5552);
var stream = "smsgateway-tx02-cut-" + Guid.NewGuid().ToString("N");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER")
    ?? throw new InvalidOperationException("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD")
    ?? throw new InvalidOperationException("TX02_RABBIT_PASSWORD is required.");
var timeout = TimeSpan.FromSeconds(15);
var directConfig = new StreamSystemConfig { Endpoints = [endpoint], UserName = user, Password = password };
if (args is ["--sql-ownership"])
{
    await SqlOwnershipTest.RunAsync(directConfig, endpoint, timeout);
    return;
}

if (args.Length != 0)
    throw new ArgumentException("Expected no arguments or --sql-ownership.");

var direct = await StreamSystem.Create(directConfig);
try
{
    await direct.CreateStream(new StreamSpec(stream));
    try
    {
        await using (var relay = new ConfirmationCutRelay(endpoint))
        {
            var original = await StreamSystem.Create(directConfig with
            {
                Endpoints = [relay.Endpoint],
                AddressResolver = new AddressResolver(relay.Endpoint)
            });
            try
            {
                var delivered = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
                var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var producer = await original.CreateRawProducer(new RawProducerConfig(stream)
                {
                    Reference = producerName,
                    ConfirmHandler = result => delivered.TrySetResult(result),
                    ConnectionClosedHandler = _ =>
                    {
                        disconnected.TrySetResult();
                        return Task.CompletedTask;
                    }
                });
                try
                {
                    await producer.Send(eventId, Encode(payload));
                    await relay.Cut.WaitAsync(timeout);
                    await disconnected.Task.WaitAsync(timeout);
                    if (delivered.Task.IsCompleted)
                        throw new InvalidOperationException("The first producer received a result before disconnecting.");
                    Console.WriteLine("BROKER_CONFIRM_INTERCEPTED_TCP_RESET_CLIENT_DISCONNECTED");
                }
                finally { await producer.Close(); }
            }
            finally { await original.Close(); }
        }

        var replay = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var end = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var recovery = await direct.CreateRawProducer(new RawProducerConfig(stream)
        {
            Reference = producerName,
            ConfirmHandler = result =>
            {
                if (result.PublishingId == eventId) replay.TrySetResult(result);
                if (result.PublishingId == markerId) end.TrySetResult(result);
            }
        });
        try
        {
            if (await recovery.GetLastPublishingId() != eventId)
                throw new InvalidOperationException("The broker did not retain the first publishing ID.");
            await recovery.Send(eventId, Encode(payload));
            await RequireConfirmationAsync(replay.Task);
            await recovery.Send(markerId, Encode(marker));
            await RequireConfirmationAsync(end.Task);
        }
        finally { await recovery.Close(); }

        var seen = new List<string>();
        var contents = new TaskCompletionSource<string[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await direct.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = (_, _, message) =>
            {
                var body = Encoding.UTF8.GetString(message.Data.Contents.ToArray());
                seen.Add(body);
                if (body == marker) contents.TrySetResult(seen.ToArray());
                return Task.CompletedTask;
            }
        });
        try
        {
            var messages = await contents.Task.WaitAsync(timeout);
            if (!messages.SequenceEqual([payload, marker]))
                throw new InvalidOperationException("Replay did not leave exactly one copy before the marker.");
            Console.WriteLine("REPLAY_CONFIRMED_SINGLE_COPY_VERIFIED");
        }
        finally { await consumer.Close(); }
    }
    finally { await direct.DeleteStream(stream); }
}
finally { await direct.Close(); }

static Message Encode(string value) => new(Encoding.UTF8.GetBytes(value));

async Task RequireConfirmationAsync(Task<Confirmation> task)
{
    var result = await task.WaitAsync(timeout);
    if (result.Code != ResponseCode.Ok)
        throw new InvalidOperationException($"Broker publication failed: {result.Code}.");
}
