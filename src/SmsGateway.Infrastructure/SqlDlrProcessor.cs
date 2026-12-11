using System.Data;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public enum DlrProcessingState { PendingCorrelation, Linked, Duplicate, Quarantined }

/// <summary>Atomic TX08 raw inbox, semantic dedup, delivery projection, and unapplied finance review intent.</summary>
public sealed class SqlDlrProcessor(string connectionString)
{
    public async Task<DlrProcessingState> StoreAndApplyAsync(DlrReceipt receipt, CancellationToken token)
    {
        QuorumDlrIngress.Validate(receipt);
        receipt = receipt with { ReceivedAt = receipt.ReceivedAt.AddTicks(-(receipt.ReceivedAt.Ticks % TimeSpan.TicksPerMillisecond)) };
        var hash = SHA256.HashData(receipt.RawPayload);
        var parsed = Parse(receipt.RawPayload);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        try
        {
            await using var existing = Command(connection, transaction, """
                SELECT ProviderAccount, PayloadHash, RawPayload, ReceivedAt, ProcessingState
                FROM integration.InboundReceipts WITH (UPDLOCK, HOLDLOCK) WHERE ReceiptId = @id;
                """, ("@id", SqlDbType.UniqueIdentifier, receipt.ReceiptId));
            var wasPresent = false;
            string? oldState = null;
            bool conflicting = false;
            await using (var row = await existing.ExecuteReaderAsync(token))
            {
                if (await row.ReadAsync(token))
                {
                    wasPresent = true;
                    conflicting = row.GetString(0) != receipt.ProviderAccount
                        || !row.GetFieldValue<byte[]>(1).AsSpan().SequenceEqual(hash)
                        || !row.GetFieldValue<byte[]>(2).AsSpan().SequenceEqual(receipt.RawPayload)
                        || row.GetDateTime(3) != receipt.ReceivedAt;
                    oldState = row.GetString(4);
                }
            }
            if (!wasPresent)
            {
                await ExecuteAsync(connection, transaction, """
                    INSERT integration.InboundReceipts
                        (ReceiptId, ProviderAccount, PayloadHash, RawPayload, ReceivedAt, StoredAt, ProcessingState)
                    VALUES (@id, @provider, @hash, @raw, @received, SYSUTCDATETIME(), 'PendingCorrelation');
                    """, token, ("@id", SqlDbType.UniqueIdentifier, receipt.ReceiptId),
                    ("@provider", SqlDbType.VarChar, receipt.ProviderAccount), ("@hash", SqlDbType.Binary, hash),
                    ("@raw", SqlDbType.VarBinary, receipt.RawPayload), ("@received", SqlDbType.DateTime2, receipt.ReceivedAt));
            }
            else if (conflicting)
            {
                await QuarantineAsync(connection, transaction, receipt, hash, "ReceiptIdentityConflict", false, token);
                await transaction.CommitAsync(token);
                return DlrProcessingState.Quarantined;
            }
            else if (oldState is "Linked" or "Duplicate" or "Quarantined")
            {
                await transaction.CommitAsync(token);
                return Enum.Parse<DlrProcessingState>(oldState);
            }

            if (parsed is null)
            {
                await QuarantineAsync(connection, transaction, receipt, hash, "InvalidPayload", true, token);
                await transaction.CommitAsync(token);
                return DlrProcessingState.Quarantined;
            }

            Guid? matchedAttempt = null;
            long partId = 0;
            var ambiguousExternalId = false;
            await using (var lookup = Command(connection, transaction, """
                SELECT c.AttemptId, c.PartId
                FROM integration.ProviderAttemptCorrelations c WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.SubmitResults r ON r.ResultEventId = c.AcceptedEvidenceId AND r.AttemptId = c.AttemptId
                JOIN messaging.SendAttempts a ON a.AttemptId = c.AttemptId AND a.PartId = c.PartId
                WHERE c.ProviderAccount = @provider AND c.ExternalId = @external
                  AND r.Outcome = 'Accepted' AND r.ProviderMessageId = c.ExternalId
                  AND a.ProviderAccount = c.ProviderAccount;
                """, ("@provider", SqlDbType.VarChar, receipt.ProviderAccount),
                ("@external", SqlDbType.VarChar, parsed.ExternalId)))
            await using (var row = await lookup.ExecuteReaderAsync(token))
            {
                if (await row.ReadAsync(token))
                {
                    matchedAttempt = row.GetGuid(0);
                    partId = row.GetInt64(1);
                    ambiguousExternalId = await row.ReadAsync(token);
                }
            }
            if (ambiguousExternalId)
            {
                await QuarantineAsync(connection, transaction, receipt, hash, "AmbiguousExternalId", true, token);
                await transaction.CommitAsync(token);
                return DlrProcessingState.Quarantined;
            }
            if (matchedAttempt is not Guid attemptId)
            {
                await transaction.CommitAsync(token);
                return DlrProcessingState.PendingCorrelation;
            }

            bool? sameSemantic = null;
            await using (var lookup = Command(connection, transaction, """
                SELECT e.AttemptId, e.Outcome, r.PayloadHash
                FROM integration.DlrSemanticEvents e WITH (UPDLOCK, HOLDLOCK)
                JOIN integration.InboundReceipts r ON r.ReceiptId = e.ReceiptId
                WHERE e.ProviderAccount = @provider AND e.ProviderEventId = @event;
                """, ("@provider", SqlDbType.VarChar, receipt.ProviderAccount),
                ("@event", SqlDbType.VarChar, parsed.ProviderEventId)))
            await using (var row = await lookup.ExecuteReaderAsync(token))
            {
                if (await row.ReadAsync(token))
                    sameSemantic = row.GetGuid(0) == attemptId && row.GetString(1) == parsed.Outcome
                        && row.GetFieldValue<byte[]>(2).AsSpan().SequenceEqual(hash);
            }
            if (sameSemantic == true)
            {
                await SetStateAsync(connection, transaction, receipt.ReceiptId, "Duplicate", token);
                await transaction.CommitAsync(token);
                return DlrProcessingState.Duplicate;
            }
            if (sameSemantic == false)
            {
                await QuarantineAsync(connection, transaction, receipt, hash, "SemanticIdentityConflict", true, token);
                await transaction.CommitAsync(token);
                return DlrProcessingState.Quarantined;
            }

            string? previousOutcome;
            await using (var lookup = Command(connection, transaction, """
                SELECT Outcome FROM integration.PartDeliveryStates WITH (UPDLOCK, HOLDLOCK) WHERE PartId = @part;
                """, ("@part", SqlDbType.BigInt, partId)))
                previousOutcome = (string?)await lookup.ExecuteScalarAsync(token);
            if (previousOutcome is not null && previousOutcome != parsed.Outcome)
            {
                await QuarantineAsync(connection, transaction, receipt, hash, "TerminalStatusConflict", true, token);
                await transaction.CommitAsync(token);
                return DlrProcessingState.Quarantined;
            }

            await ExecuteAsync(connection, transaction, """
                INSERT integration.DlrSemanticEvents
                    (ProviderAccount, ProviderEventId, ReceiptId, AttemptId, PartId, Outcome, RecordedAt)
                VALUES (@provider, @event, @id, @attempt, @part, @outcome, SYSUTCDATETIME());
                """, token, ("@provider", SqlDbType.VarChar, receipt.ProviderAccount),
                ("@event", SqlDbType.VarChar, parsed.ProviderEventId),
                ("@id", SqlDbType.UniqueIdentifier, receipt.ReceiptId),
                ("@attempt", SqlDbType.UniqueIdentifier, attemptId),
                ("@part", SqlDbType.BigInt, partId), ("@outcome", SqlDbType.VarChar, parsed.Outcome));
            if (previousOutcome is null)
            {
                await ExecuteAsync(connection, transaction, """
                    INSERT integration.PartDeliveryStates (PartId, Outcome, LastReceiptId, UpdatedAt)
                    VALUES (@part, @outcome, @id, SYSUTCDATETIME());
                    INSERT customer.DlrFinancialReviewIntents
                        (PartId, SourceReceiptId, AttemptId, Outcome, CreatedAt)
                    VALUES (@part, @id, @attempt, @outcome, SYSUTCDATETIME());
                    """, token, ("@part", SqlDbType.BigInt, partId),
                    ("@outcome", SqlDbType.VarChar, parsed.Outcome),
                    ("@id", SqlDbType.UniqueIdentifier, receipt.ReceiptId),
                    ("@attempt", SqlDbType.UniqueIdentifier, attemptId));
            }
            await SetStateAsync(connection, transaction, receipt.ReceiptId, "Linked", token);
            await transaction.CommitAsync(token);
            return DlrProcessingState.Linked;
        }
        catch
        {
            try { await transaction.RollbackAsync(CancellationToken.None); } catch { }
            throw;
        }
    }

    public async Task<DlrProcessingState> ReconcileStoredAsync(Guid receiptId, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var query = Command(connection, null, """
            SELECT ProviderAccount, RawPayload, ReceivedAt FROM integration.InboundReceipts WHERE ReceiptId = @id;
            """, ("@id", SqlDbType.UniqueIdentifier, receiptId));
        await using var row = await query.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token)) throw new InvalidOperationException("The stored DLR does not exist.");
        var receipt = new DlrReceipt(receiptId, row.GetString(0), row.GetFieldValue<byte[]>(1),
            DateTime.SpecifyKind(row.GetDateTime(2), DateTimeKind.Utc));
        await row.DisposeAsync();
        return await StoreAndApplyAsync(receipt, token);
    }

    public async Task<Guid?> ReconcilePendingAsync(Guid? after, int maximum, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maximum, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maximum, 500);
        var ids = new List<Guid>(maximum);
        await using (var connection = new SqlConnection(connectionString))
        {
            await connection.OpenAsync(token);
            await using var query = new SqlCommand("""
                SELECT TOP (@maximum) ReceiptId FROM integration.InboundReceipts
                WHERE ProcessingState = 'PendingCorrelation' AND (@after IS NULL OR ReceiptId > @after)
                ORDER BY ReceiptId;
                """, connection);
            query.Parameters.Add("@maximum", SqlDbType.Int).Value = maximum;
            query.Parameters.Add("@after", SqlDbType.UniqueIdentifier).Value = (object?)after ?? DBNull.Value;
            await using var rows = await query.ExecuteReaderAsync(token);
            while (await rows.ReadAsync(token)) ids.Add(rows.GetGuid(0));
        }
        foreach (var id in ids)
        {
            token.ThrowIfCancellationRequested();
            await ReconcileStoredAsync(id, token);
        }
        return ids.Count == maximum ? ids[^1] : null;
    }

    private static async Task QuarantineAsync(SqlConnection connection, SqlTransaction transaction,
        DlrReceipt receipt, byte[] hash, string reason, bool updateState, CancellationToken token)
    {
        await ExecuteAsync(connection, transaction, """
            IF NOT EXISTS (SELECT 1 FROM integration.DlrQuarantine WITH (UPDLOCK, HOLDLOCK)
                WHERE ReceiptId = @id AND PayloadHash = @hash)
                INSERT integration.DlrQuarantine (ReceiptId, PayloadHash, RawPayload, Reason, CreatedAt)
                VALUES (@id, @hash, @raw, @reason, SYSUTCDATETIME());
            """, token, ("@id", SqlDbType.UniqueIdentifier, receipt.ReceiptId),
            ("@hash", SqlDbType.Binary, hash), ("@raw", SqlDbType.VarBinary, receipt.RawPayload),
            ("@reason", SqlDbType.VarChar, reason));
        if (updateState) await SetStateAsync(connection, transaction, receipt.ReceiptId, "Quarantined", token);
    }

    private static Task SetStateAsync(SqlConnection connection, SqlTransaction transaction, Guid id,
        string state, CancellationToken token) => ExecuteAsync(connection, transaction,
        "UPDATE integration.InboundReceipts SET ProcessingState = @state WHERE ReceiptId = @id;", token,
        ("@state", SqlDbType.VarChar, state), ("@id", SqlDbType.UniqueIdentifier, id));

    private static async Task ExecuteAsync(SqlConnection connection, SqlTransaction transaction, string sql,
        CancellationToken token, params (string Name, SqlDbType Type, object Value)[] parameters)
    {
        await using var command = Command(connection, transaction, sql, parameters);
        await command.ExecuteNonQueryAsync(token);
    }

    private static SqlCommand Command(SqlConnection connection, SqlTransaction? transaction, string sql,
        params (string Name, SqlDbType Type, object Value)[] parameters)
    {
        var command = new SqlCommand(sql, connection, transaction);
        foreach (var (name, type, value) in parameters)
            command.Parameters.Add(name, type).Value = value;
        return command;
    }

    private static ParsedDlr? Parse(byte[] raw)
    {
        try
        {
            using var json = JsonDocument.Parse(raw);
            var root = json.RootElement;
            var external = root.GetProperty("externalId").GetString();
            var eventId = root.GetProperty("providerEventId").GetString();
            var outcome = root.GetProperty("outcome").GetString();
            if (InvalidId(external) || InvalidId(eventId) || outcome is not ("Delivered" or "Failed"))
                return null;
            return new ParsedDlr(external!, eventId!, outcome);
        }
        catch (Exception error) when (error is JsonException or KeyNotFoundException or InvalidOperationException)
        {
            return null;
        }
    }

    private static bool InvalidId(string? value) => value is null || string.IsNullOrWhiteSpace(value)
        || value.Length > 128 || value.Any(c => c is < '!' or > '~');

    private sealed record ParsedDlr(string ExternalId, string ProviderEventId, string Outcome);
}
