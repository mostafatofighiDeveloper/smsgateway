using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlPartScheduler(string connectionString)
{
    public async Task ScheduleAsync(long customer, long part, DateTime notBeforeUtc, CancellationToken token)
        => await ScheduleAsync(customer, part, notBeforeUtc, null, token);

    public async Task ScheduleAsync(long customer, long part, DateTime notBeforeUtc, DateTime? expiresAtUtc, CancellationToken token)
    {
        if (customer <= 0 || part <= 0 || notBeforeUtc.Kind != DateTimeKind.Utc)
            throw new ArgumentException("A customer, part and UTC schedule are required.");
        if (expiresAtUtc is { } expiry && (expiry.Kind != DateTimeKind.Utc || expiry <= notBeforeUtc))
            throw new ArgumentException("Expiry must be UTC and later than the send time.");
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var command = new SqlCommand("""
            SET XACT_ABORT ON;
            BEGIN TRANSACTION;
            IF NOT EXISTS (SELECT 1 FROM messaging.Parts p WITH (UPDLOCK,HOLDLOCK)
                JOIN messaging.Messages m ON m.Id=p.MessageId
                JOIN messaging.Submissions s ON s.Id=m.SubmissionId WHERE p.Id=@part AND s.CustomerId=@customer)
                THROW 51087, 'Part not found', 1;
            IF EXISTS (SELECT 1 FROM messaging.PartSchedules WHERE PartId=@part)
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM messaging.PartSchedules WHERE PartId=@part AND NotBeforeUtc=@due
                    AND ((ExpiresAtUtc IS NULL AND @expiry IS NULL) OR ExpiresAtUtc=@expiry))
                    THROW 51080, 'Schedule identity conflicts', 1;
            END
            ELSE
            BEGIN
                IF EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE PartId=@part)
                    OR EXISTS (SELECT 1 FROM messaging.SendAttempts WHERE PartId=@part)
                    THROW 51084, 'Dispatch already started', 1;
                INSERT messaging.PartSchedules(PartId,NotBeforeUtc,ExpiresAtUtc) VALUES(@part,@due,@expiry);
            END;
            COMMIT;
            """, db);
        command.Parameters.Add("@customer",SqlDbType.BigInt).Value=customer;
        command.Parameters.Add("@part",SqlDbType.BigInt).Value=part;
        var dueParameter = command.Parameters.Add("@due", SqlDbType.DateTime2);
        dueParameter.Scale = 3;
        dueParameter.Value = notBeforeUtc;
        var expiryParameter = command.Parameters.Add("@expiry", SqlDbType.DateTime2);
        expiryParameter.Scale = 3;
        expiryParameter.Value = (object?)expiresAtUtc ?? DBNull.Value;
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task<IReadOnlyList<long>> ReadDueAsync(long customer, Guid owner, long epoch, int limit, CancellationToken token)
    {
        if (customer <= 0 || owner == Guid.Empty || epoch <= 0 || limit is < 1 or > 1000)
            throw new ArgumentException("A current owner and bounded selection are required.");
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var command = new SqlCommand("""
            SELECT TOP (@limit) p.Id FROM messaging.Parts p
            JOIN messaging.Messages m ON m.Id=p.MessageId
            JOIN messaging.Submissions s ON s.Id=m.SubmissionId
            JOIN messaging.DispatchOwners owner ON owner.CustomerId=s.CustomerId
            LEFT JOIN messaging.PartSchedules schedule ON schedule.PartId=p.Id
            WHERE s.CustomerId=@customer AND owner.OwnerId=@owner AND owner.Epoch=@epoch
                AND (schedule.PartId IS NULL OR (schedule.NotBeforeUtc<=SYSUTCDATETIME()
                    AND (schedule.ExpiresAtUtc IS NULL OR schedule.ExpiresAtUtc>SYSUTCDATETIME())))
                AND EXISTS (SELECT 1 FROM integration.OutboxEvents o JOIN integration.PublicationConfirmations c
                    ON c.EventId=o.EventId AND c.ConfirmedAt=o.PublishedAt
                    WHERE o.SubmissionId=s.Id AND o.EventType='AdmissionRecorded')
                AND NOT EXISTS (SELECT 1 FROM messaging.SendAttempts WHERE PartId=p.Id)
                AND NOT EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE PartId=p.Id AND ExpiresAt>SYSUTCDATETIME())
                AND NOT EXISTS (SELECT 1 FROM messaging.PartCancellationRequests WHERE PartId=p.Id AND Outcome=0)
            ORDER BY p.Id;
            """, db);
        command.Parameters.Add("@customer",SqlDbType.BigInt).Value=customer;
        command.Parameters.Add("@owner",SqlDbType.UniqueIdentifier).Value=owner;
        command.Parameters.Add("@epoch",SqlDbType.BigInt).Value=epoch;
        command.Parameters.Add("@limit",SqlDbType.Int).Value=limit;
        var result=new List<long>();
        await using var row=await command.ExecuteReaderAsync(token);
        while(await row.ReadAsync(token)) result.Add(row.GetInt64(0));
        return result;
    }
}
