using System.Data;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Client;

namespace SmsGateway.Infrastructure;

public sealed record DlrReceipt(Guid ReceiptId, string ProviderAccount, byte[] RawPayload, DateTime ReceivedAt);

/// <summary>TX07 starts only after the caller has authenticated the provider and assigned a stable receipt ID.</summary>
public sealed class QuorumDlrIngress : IAsyncDisposable
{
    private readonly IChannel channel;
    private readonly string queue;

    private QuorumDlrIngress(IChannel channel, string queue) => (this.channel, this.queue) = (channel, queue);

    public static async Task<QuorumDlrIngress> OpenAsync(IConnection connection, string queue, CancellationToken token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queue);
        var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), token);
        return new QuorumDlrIngress(channel, queue);
    }

    public async Task AcceptAsync(DlrReceipt receipt, CancellationToken token)
    {
        Validate(receipt);
        var properties = new BasicProperties { Persistent = true, MessageId = receipt.ReceiptId.ToString("N") };
        await channel.BasicPublishAsync("", queue, mandatory: true, properties,
            JsonSerializer.SerializeToUtf8Bytes(receipt), token);
        // This channel tracks broker confirms. A returned, nacked, or ambiguous publish
        // must never authorize the external provider ACK.
    }

    public ValueTask DisposeAsync() => channel.DisposeAsync();

    internal static void Validate(DlrReceipt receipt)
    {
        if (receipt.ReceiptId == Guid.Empty || string.IsNullOrWhiteSpace(receipt.ProviderAccount)
            || receipt.ProviderAccount.Length > 128
            || receipt.ProviderAccount.Any(c => c is < '!' or > '~')
            || receipt.RawPayload is not { Length: > 0 and <= 8192 }
            || receipt.ReceivedAt.Kind != DateTimeKind.Utc)
            throw new ArgumentException("Invalid durable DLR receipt.");
    }
}

public sealed class SqlDlrReceiptStore(string connectionString)
{
    public async Task<bool> StoreAsync(DlrReceipt receipt, CancellationToken token)
    {
        QuorumDlrIngress.Validate(receipt);
        receipt = receipt with { ReceivedAt = receipt.ReceivedAt.AddTicks(-(receipt.ReceivedAt.Ticks % TimeSpan.TicksPerMillisecond)) };
        var hash = SHA256.HashData(receipt.RawPayload);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        try
        {
            await using var command = new SqlCommand("""
                INSERT integration.InboundReceipts
                    (ReceiptId, ProviderAccount, PayloadHash, RawPayload, ReceivedAt, StoredAt, ProcessingState)
                VALUES (@id, @provider, @hash, @raw, @received, SYSUTCDATETIME(), 'PendingCorrelation');
                """, connection);
            AddParameters(command, receipt, hash);
            await command.ExecuteNonQueryAsync(token);
            return true;
        }
        catch (SqlException error) when (error.Number is 2601 or 2627)
        {
            await using var check = new SqlCommand("""
                SELECT ProviderAccount, PayloadHash, RawPayload, ReceivedAt
                FROM integration.InboundReceipts WHERE ReceiptId = @id;
                """, connection);
            check.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = receipt.ReceiptId;
            await using var row = await check.ExecuteReaderAsync(token);
            if (!await row.ReadAsync(token) || row.GetString(0) != receipt.ProviderAccount
                || !row.GetFieldValue<byte[]>(1).AsSpan().SequenceEqual(hash)
                || !row.GetFieldValue<byte[]>(2).AsSpan().SequenceEqual(receipt.RawPayload)
                || row.GetDateTime(3) != receipt.ReceivedAt)
                throw new InvalidDataException("Conflicting DLR receipt identity.");
            return false;
        }
    }

    private static void AddParameters(SqlCommand command, DlrReceipt receipt, byte[] hash)
    {
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = receipt.ReceiptId;
        command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = receipt.ProviderAccount;
        command.Parameters.Add("@hash", SqlDbType.Binary, 32).Value = hash;
        command.Parameters.Add("@raw", SqlDbType.VarBinary, -1).Value = receipt.RawPayload;
        command.Parameters.Add("@received", SqlDbType.DateTime2).Value = receipt.ReceivedAt;
    }
}

public sealed class QuorumDlrConsumer
{
    private readonly IChannel channel;
    private readonly string queue;
    private readonly Func<DlrReceipt, CancellationToken, Task> persist;

    public QuorumDlrConsumer(IChannel channel, string queue, SqlDlrReceiptStore store)
    {
        this.channel = channel;
        this.queue = queue;
        persist = async (receipt, token) => { await store.StoreAsync(receipt, token); };
    }

    public QuorumDlrConsumer(IChannel channel, string queue, SqlDlrProcessor processor)
    {
        this.channel = channel;
        this.queue = queue;
        persist = async (receipt, token) => { await processor.StoreAndApplyAsync(receipt, token); };
    }

    public async Task<bool> ProcessOneAsync(CancellationToken token)
    {
        var delivery = await channel.BasicGetAsync(queue, autoAck: false, token);
        if (delivery is null) return false;
        var receipt = JsonSerializer.Deserialize<DlrReceipt>(delivery.Body.Span)
            ?? throw new InvalidDataException("Empty DLR envelope.");
        if (delivery.BasicProperties.MessageId != receipt.ReceiptId.ToString("N"))
            throw new InvalidDataException("DLR envelope ID mismatch.");
        // On any failure, the host must close this channel; the unacked delivery then requeues.
        await persist(receipt, token);
        await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, token);
        return true;
    }
}
