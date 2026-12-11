using System.Net.Http.Headers;
using System.Text.Json;

internal sealed class DeliveryWorker(SimulatorQueue queue, SimulatorSettings settings, IHttpClientFactory clients)
    : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.WhenAll(Enumerable.Range(0, settings.Workers).Select(_ => RunAsync(stoppingToken)));

    private async Task RunAsync(CancellationToken token)
    {
        await foreach (var delivery in queue.Reader.ReadAllAsync(token))
        {
            await Task.Delay(Random.Shared.Next(settings.MinDeliveryDelayMs, settings.MaxDeliveryDelayMs + 1), token);
            var payload = JsonSerializer.SerializeToUtf8Bytes(new
            {
                externalId = delivery.ProviderMessageId,
                providerEventId = delivery.ReceiptId.ToString("N"),
                outcome = delivery.Outcome
            });
            using var client = clients.CreateClient("delivery");
            var acknowledged = false;
            for (var attempt = 1; attempt <= settings.MaxCallbackAttempts; attempt++)
            {
                using var callback = new HttpRequestMessage(HttpMethod.Post, settings.CallbackUrl)
                {
                    Content = JsonContent.Create(new { delivery.ReceiptId, payload, delivery.ReceivedAt })
                };
                callback.Headers.Authorization = new AuthenticationHeaderValue("Bearer", settings.DlrToken);
                try
                {
                    using var response = await client.SendAsync(callback, HttpCompletionOption.ResponseHeadersRead, token);
                    acknowledged = response.StatusCode == System.Net.HttpStatusCode.NoContent;
                    if (acknowledged) break;
                    if ((int)response.StatusCode is >= 400 and < 500 and not 429 and not 408) break;
                }
                catch (HttpRequestException) { }
                catch (OperationCanceledException) when (!token.IsCancellationRequested) { }
                if (attempt < settings.MaxCallbackAttempts) await Task.Delay(TimeSpan.FromSeconds(attempt), token);
            }
            queue.Complete(delivery.RequestId, acknowledged);
        }
    }
}
