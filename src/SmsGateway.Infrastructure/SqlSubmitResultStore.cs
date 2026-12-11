using System.Data;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Domain;

namespace SmsGateway.Infrastructure;

/// <summary>Persists stable TX05 intent and immutable TX06 result; only accepted evidence creates DLR correlation.</summary>
public sealed class SqlSubmitResultStore(string connectionString) : ISubmitResultStore
{
    public async Task<bool> RecordIntentAsync(SendAttempt attempt, int attemptNo, string providerAccount,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(attempt);
        ValidateProvider(providerAccount);
        if (attemptNo <= 0) throw new ArgumentOutOfRangeException(nameof(attemptNo));
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        try
        {
            await using var command = new SqlCommand("""
                INSERT messaging.SendAttempts (AttemptId, PartId, AttemptNo, ProviderAccount, Epoch, State, IntentRecordedAt)
                VALUES (@attempt, @part, @number, @provider, @epoch, 'IntentRecorded', SYSUTCDATETIME());
                """, connection);
            command.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attempt.Id;
            command.Parameters.Add("@part", SqlDbType.BigInt).Value = attempt.PartId;
            command.Parameters.Add("@number", SqlDbType.Int).Value = attemptNo;
            command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = providerAccount;
            command.Parameters.Add("@epoch", SqlDbType.BigInt).Value = attempt.Epoch;
            await command.ExecuteNonQueryAsync(token);
            return true;
        }
        catch (SqlException error) when (error.Number is 2601 or 2627)
        {
            await using var check = new SqlCommand("""
                SELECT PartId, AttemptNo, ProviderAccount, Epoch FROM messaging.SendAttempts WHERE AttemptId = @attempt;
                """, connection);
            check.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attempt.Id;
            await using var row = await check.ExecuteReaderAsync(token);
            if (!await row.ReadAsync(token) || row.GetInt64(0) != attempt.PartId || row.GetInt32(1) != attemptNo
                || row.GetString(2) != providerAccount || row.GetInt64(3) != attempt.Epoch)
                throw new InvalidDataException("Conflicting TX05 durable intent.");
            return false;
        }
    }

    public async Task<SubmitResult?> FindResultAsync(Guid attemptId, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("SELECT ResultPayload FROM messaging.SubmitResults WHERE AttemptId = @attempt;", connection);
        command.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attemptId;
        var value = await command.ExecuteScalarAsync(token);
        return value is byte[] payload ? JsonSerializer.Deserialize<SubmitResult>(payload)
            ?? throw new InvalidDataException("Stored TX06 result is invalid.") : null;
    }

    public async Task<bool> RecordResultAsync(Guid attemptId, SubmitResult result, CancellationToken token)
    {
        if (attemptId == Guid.Empty || result.ResultEventId == Guid.Empty
            || result.Outcome is AttemptState.IntentRecorded || !Enum.IsDefined(result.Outcome)
            || result.Evidence is not { Length: > 0 and <= 8192 })
            throw new ArgumentException("Invalid TX06 result.");
        if (result.Outcome == AttemptState.Accepted)
            ValidateProvider(result.ProviderMessageId ?? throw new ArgumentException("Accepted result requires provider ID."));
        else if (result.ProviderMessageId is not null)
            throw new ArgumentException("Only accepted TX06 results may carry a provider message ID.");
        var hash = SHA256.HashData(result.Evidence);
        var outcome = result.Outcome.ToString();
        var payload = JsonSerializer.SerializeToUtf8Bytes(result);
        if (payload.Length > 16_384) throw new ArgumentException("TX06 result envelope is too large.");
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        try
        {
            string provider;
            long part;
            string state;
            await using (var read = new SqlCommand("""
                SELECT PartId, ProviderAccount, State FROM messaging.SendAttempts WITH (UPDLOCK, HOLDLOCK)
                WHERE AttemptId = @attempt;
                """, connection, transaction))
            {
                read.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attemptId;
                await using var row = await read.ExecuteReaderAsync(token);
                if (!await row.ReadAsync(token)) throw new InvalidOperationException("TX05 durable intent not found.");
                part = row.GetInt64(0); provider = row.GetString(1); state = row.GetString(2);
            }
            bool identicalReplay = false;
            await using (var prior = new SqlCommand("""
                SELECT ResultEventId, Outcome, ProviderMessageId, PayloadHash FROM messaging.SubmitResults WITH (UPDLOCK, HOLDLOCK)
                WHERE AttemptId = @attempt;
                """, connection, transaction))
            {
                prior.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attemptId;
                await using var row = await prior.ExecuteReaderAsync(token);
                if (await row.ReadAsync(token))
                {
                    identicalReplay = row.GetGuid(0) == result.ResultEventId && row.GetString(1) == outcome
                        && (row.IsDBNull(2) ? result.ProviderMessageId is null : row.GetString(2) == result.ProviderMessageId)
                        && row.GetFieldValue<byte[]>(3).AsSpan().SequenceEqual(hash);
                }
            }
            if (identicalReplay)
            {
                await transaction.CommitAsync(token);
                return false;
            }
            if (state != nameof(AttemptState.IntentRecorded))
                throw new InvalidOperationException("TX06 result cannot overwrite a terminal attempt.");
            await using (var insert = new SqlCommand("""
                INSERT messaging.SubmitResults(ResultEventId, AttemptId, Outcome, ProviderMessageId, ResultPayload, PayloadHash, RecordedAt)
                VALUES (@event, @attempt, @outcome, @external, @payload, @hash, SYSUTCDATETIME());
                UPDATE messaging.SendAttempts SET State = @outcome WHERE AttemptId = @attempt AND State = 'IntentRecorded';
                IF @@ROWCOUNT <> 1 THROW 51071, 'TX06 state changed concurrently', 1;
                """, connection, transaction))
            {
                insert.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = result.ResultEventId;
                insert.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attemptId;
                insert.Parameters.Add("@outcome", SqlDbType.VarChar, 32).Value = outcome;
                insert.Parameters.Add("@external", SqlDbType.VarChar, 128).Value = (object?)result.ProviderMessageId ?? DBNull.Value;
                insert.Parameters.Add("@payload", SqlDbType.VarBinary, -1).Value = payload;
                insert.Parameters.Add("@hash", SqlDbType.Binary, 32).Value = hash;
                await insert.ExecuteNonQueryAsync(token);
            }
            if (result.Outcome == AttemptState.Accepted)
            {
                await using var correlation = new SqlCommand("""
                    INSERT integration.ProviderAttemptCorrelations
                        (AttemptId, PartId, ProviderAccount, ExternalId, AcceptedEvidenceId, AcceptedAt)
                    VALUES (@attempt, @part, @provider, @external, @event, SYSUTCDATETIME());
                    """, connection, transaction);
                correlation.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attemptId;
                correlation.Parameters.Add("@part", SqlDbType.BigInt).Value = part;
                correlation.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
                correlation.Parameters.Add("@external", SqlDbType.VarChar, 128).Value = result.ProviderMessageId!;
                correlation.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = result.ResultEventId;
                await correlation.ExecuteNonQueryAsync(token);
            }
            await transaction.CommitAsync(token);
            return true;
        }
        catch
        {
            try { await transaction.RollbackAsync(CancellationToken.None); } catch { }
            throw;
        }
    }

    private static void ValidateProvider(string value)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > 128 || value.Any(c => c is < '!' or > '~'))
            throw new ArgumentException("Invalid provider account or message ID.");
    }
}
