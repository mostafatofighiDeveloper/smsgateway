using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211113000_DispatchClaims")]
public sealed class DispatchClaims : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE messaging.DispatchOwners (
                CustomerId bigint PRIMARY KEY REFERENCES customer.Customers(Id),
                OwnerId uniqueidentifier NOT NULL,
                Epoch bigint NOT NULL CHECK (Epoch > 0)
            );
            CREATE TABLE messaging.DispatchClaims (
                AttemptId uniqueidentifier PRIMARY KEY,
                PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                AttemptNo int NOT NULL CHECK (AttemptNo > 0),
                ProviderAccountId bigint NOT NULL CHECK (ProviderAccountId > 0),
                ProviderAccount varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                OwnerId uniqueidentifier NOT NULL,
                Epoch bigint NOT NULL CHECK (Epoch > 0),
                ExpiresAt datetime2(3) NOT NULL
            );
            CREATE INDEX IX_DispatchClaims_PartEpoch ON messaging.DispatchClaims (PartId, Epoch, ExpiresAt);
            """);
        migrationBuilder.Sql("""
            CREATE PROCEDURE messaging.TransferDispatchOwner
                @Customer bigint, @OldOwner uniqueidentifier, @Epoch bigint, @NewOwner uniqueidentifier
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;
                IF NOT EXISTS (SELECT 1 FROM messaging.DispatchOwners WITH (UPDLOCK, HOLDLOCK)
                    WHERE CustomerId = @Customer AND OwnerId = @OldOwner AND Epoch = @Epoch)
                    THROW 51081, 'Dispatch owner or epoch is stale', 1;
                IF EXISTS (SELECT 1 FROM messaging.SendAttempts a
                    JOIN messaging.Parts p ON p.Id = a.PartId
                    JOIN messaging.Messages m ON m.Id = p.MessageId
                    JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                    WHERE s.CustomerId = @Customer AND a.State = 'IntentRecorded')
                    THROW 51084, 'Resolve in-flight dispatch intents before changing ownership', 1;
                UPDATE messaging.DispatchOwners SET OwnerId = @NewOwner, Epoch = Epoch + 1
                WHERE CustomerId = @Customer;
                COMMIT;
            END;
            """);
        migrationBuilder.Sql(GuardDispatchDefinition);
    }

    internal const string GuardDispatchDefinition = """
            CREATE OR ALTER PROCEDURE messaging.GuardDispatch
                @Attempt uniqueidentifier, @Part bigint, @Number int, @ProviderId bigint, @Provider varchar(128),
                @Owner uniqueidentifier, @Epoch bigint, @RecordIntent bit
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;

                DECLARE @submission bigint, @customer bigint;
                SELECT @submission = m.SubmissionId, @customer = s.CustomerId
                FROM messaging.Parts p WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                WHERE p.Id = @Part;

                IF EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE AttemptId = @Attempt)
                    AND NOT EXISTS (SELECT 1 FROM messaging.DispatchClaims
                        WHERE AttemptId = @Attempt AND PartId = @Part AND AttemptNo = @Number
                        AND ProviderAccountId = @ProviderId AND ProviderAccount = @Provider AND OwnerId = @Owner AND Epoch = @Epoch)
                    THROW 51080, 'Conflicting dispatch claim identity', 1;

                IF EXISTS (SELECT 1 FROM messaging.SendAttempts WHERE AttemptId = @Attempt)
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE AttemptId = @Attempt)
                        THROW 51080, 'Attempt predates durable dispatch claims and requires reconciliation', 1;
                    COMMIT;
                    SELECT CAST(0 AS bit);
                    RETURN;
                END;

                IF NOT EXISTS (SELECT 1 FROM messaging.DispatchOwners WITH (UPDLOCK, HOLDLOCK)
                    WHERE CustomerId = @customer AND OwnerId = @Owner AND Epoch = @Epoch)
                    THROW 51081, 'Dispatch owner or epoch is stale', 1;

                IF NOT EXISTS (SELECT 1 FROM messaging.AdmissionReservations r WITH (UPDLOCK, HOLDLOCK)
                    JOIN customer.AdmissionHoldPostings h
                      ON h.SubmissionId = r.SubmissionId AND h.Currency = r.Currency AND h.AmountMinor = r.TotalMinor
                    WHERE r.SubmissionId = @submission AND r.TotalMinor = CONVERT(decimal(38,0), r.UnitPriceMinor) *
                        (SELECT COUNT_BIG(*) FROM messaging.Parts p JOIN messaging.Messages m ON m.Id = p.MessageId
                         WHERE m.SubmissionId = @submission))
                    THROW 51082, 'Dispatch requires a valid admission reservation and hold', 1;

                IF NOT EXISTS (SELECT 1 FROM integration.OutboxEvents o JOIN integration.PublicationConfirmations c
                    ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
                    WHERE o.SubmissionId = @submission AND o.EventType = 'AdmissionRecorded')
                    THROW 51083, 'Dispatch requires confirmed admission publication', 1;

                IF EXISTS (SELECT 1 FROM messaging.SendAttempts WITH (UPDLOCK, HOLDLOCK)
                    WHERE PartId = @Part AND State NOT IN ('DefinitiveRejected', 'FailedBeforeSubmit'))
                    THROW 51084, 'Part has an accepted or unresolved send attempt', 1;
                IF @Number <> (SELECT COALESCE(MAX(CONVERT(bigint, AttemptNo)), 0) + 1
                               FROM messaging.SendAttempts WHERE PartId = @Part)
                    THROW 51084, 'Dispatch attempt number is stale', 1;

                DECLARE @now datetime2(3) = SYSUTCDATETIME();
                IF @RecordIntent = 0
                BEGIN
                    IF EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE AttemptId = @Attempt AND ExpiresAt > @now)
                    BEGIN
                        COMMIT;
                        SELECT CAST(0 AS bit);
                        RETURN;
                    END;
                    IF EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE AttemptId = @Attempt)
                       OR EXISTS (SELECT 1 FROM messaging.DispatchClaims
                          WHERE PartId = @Part AND Epoch = @Epoch AND AttemptNo = @Number AND ExpiresAt > @now)
                        THROW 51085, 'Dispatch claim is expired or held by another attempt', 1;
                    INSERT messaging.DispatchClaims
                        (AttemptId, PartId, AttemptNo, ProviderAccountId, ProviderAccount, OwnerId, Epoch, ExpiresAt)
                    VALUES (@Attempt, @Part, @Number, @ProviderId, @Provider, @Owner, @Epoch, DATEADD(second, 30, @now));
                END
                ELSE
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM messaging.DispatchClaims WHERE AttemptId = @Attempt AND ExpiresAt > @now)
                        THROW 51085, 'Dispatch claim is missing or expired', 1;
                    INSERT messaging.SendAttempts (AttemptId, PartId, AttemptNo, ProviderAccount, Epoch, State, IntentRecordedAt)
                    VALUES (@Attempt, @Part, @Number, @Provider, @Epoch, 'IntentRecorded', @now);
                END;
                COMMIT;
                SELECT CAST(1 AS bit);
            END;
            """;

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        DROP PROCEDURE messaging.GuardDispatch;
        DROP PROCEDURE messaging.TransferDispatchOwner;
        DROP TABLE messaging.DispatchClaims;
        DROP TABLE messaging.DispatchOwners;
        """);
}
