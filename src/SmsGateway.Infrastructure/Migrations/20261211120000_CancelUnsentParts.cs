using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211120000_CancelUnsentParts")]
public sealed class CancelUnsentParts : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE messaging.PartCancellationRequests (
                OperationId uniqueidentifier PRIMARY KEY,
                PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                Outcome tinyint NOT NULL CHECK (Outcome IN (0, 1, 2)),
                RecordedAt datetime2(3) NOT NULL
            );
            CREATE UNIQUE INDEX UX_PartCancellationRequests_Cancelled
                ON messaging.PartCancellationRequests(PartId) WHERE Outcome = 0;
            CREATE TABLE customer.AdmissionReleasePostings (
                OperationId uniqueidentifier PRIMARY KEY REFERENCES messaging.PartCancellationRequests(OperationId),
                PartId bigint NOT NULL UNIQUE REFERENCES messaging.Parts(Id),
                SubmissionId bigint NOT NULL REFERENCES messaging.AdmissionReservations(SubmissionId),
                Currency char(3) NOT NULL,
                AmountMinor bigint NOT NULL CHECK (AmountMinor > 0),
                RecordedAt datetime2(3) NOT NULL
            );
            CREATE INDEX IX_AdmissionReleasePostings_Submission ON customer.AdmissionReleasePostings(SubmissionId);
            """);
        migrationBuilder.Sql("""
            CREATE VIEW customer.AdmissionReleaseLedger AS
            SELECT p.OperationId, p.PartId, p.SubmissionId, s.CustomerId, p.Currency, p.RecordedAt, line.AccountKind, line.AmountMinor
            FROM customer.AdmissionReleasePostings p JOIN messaging.Submissions s ON s.Id = p.SubmissionId
            CROSS APPLY (VALUES ('Held', -p.AmountMinor), ('Available', p.AmountMinor)) line(AccountKind, AmountMinor);
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_AdmissionReleasePostings_Immutable
            ON customer.AdmissionReleasePostings INSTEAD OF UPDATE, DELETE AS
                THROW 51020, 'Release postings are immutable', 1;
            """);
        migrationBuilder.Sql("""
            CREATE PROCEDURE messaging.CancelUnsentPart
                @Operation uniqueidentifier, @Customer bigint, @Part bigint
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;
                DECLARE @submission bigint;
                SELECT @submission = m.SubmissionId
                FROM messaging.Parts p WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                WHERE p.Id = @Part AND s.CustomerId = @Customer;
                IF @submission IS NULL THROW 51087, 'Part not found in authorized customer scope', 1;

                DECLARE @priorPart bigint, @outcome tinyint;
                SELECT @priorPart = PartId, @outcome = Outcome
                FROM messaging.PartCancellationRequests WITH (UPDLOCK, HOLDLOCK)
                WHERE OperationId = @Operation;
                IF @priorPart IS NOT NULL
                BEGIN
                    IF @priorPart <> @Part THROW 51088, 'Cancellation operation identity conflicts', 1;
                    COMMIT;
                    SELECT @outcome AS Outcome, CAST(1 AS bit) AS IsReplay;
                    RETURN;
                END;

                SET @outcome = CASE
                    WHEN EXISTS (SELECT 1 FROM messaging.PartCancellationRequests WHERE PartId = @Part AND Outcome = 0)
                        THEN 2
                    WHEN EXISTS (
                        SELECT 1 FROM messaging.SendAttempts a WITH (UPDLOCK, HOLDLOCK)
                        WHERE a.PartId = @Part AND NOT EXISTS (
                            SELECT 1 FROM messaging.SubmitResults r
                            WHERE r.AttemptId = a.AttemptId AND r.Outcome = a.State
                              AND r.Outcome IN ('DefinitiveRejected','FailedBeforeSubmit')))
                        THEN 1
                    ELSE 0
                END;
                DECLARE @now datetime2(3) = SYSUTCDATETIME();
                INSERT messaging.PartCancellationRequests VALUES (@Operation, @Part, @outcome, @now);

                IF @outcome = 0
                BEGIN
                    -- TX10 uses the same part lock and the TX12 proof above in the same commit.
                    DECLARE @amount bigint, @held bigint, @currency char(3), @alreadyReleased decimal(38,0);
                    SELECT @amount = r.UnitPriceMinor, @currency = h.Currency, @held = h.AmountMinor
                    FROM messaging.AdmissionReservations r WITH (UPDLOCK, HOLDLOCK)
                    JOIN customer.AdmissionHoldPostings h
                      ON h.SubmissionId = r.SubmissionId AND h.Currency = r.Currency AND h.AmountMinor = r.TotalMinor
                    WHERE r.SubmissionId = @submission AND r.TotalMinor = CONVERT(decimal(38,0), r.UnitPriceMinor) *
                        (SELECT COUNT_BIG(*) FROM messaging.Parts p JOIN messaging.Messages m ON m.Id = p.MessageId
                         WHERE m.SubmissionId = @submission);
                    SELECT @alreadyReleased = COALESCE(SUM(CONVERT(decimal(38,0), AmountMinor)), 0)
                    FROM customer.AdmissionReleasePostings WHERE SubmissionId = @submission;
                    IF @amount IS NULL OR @alreadyReleased + @amount > @held
                        THROW 51089, 'No matching remaining reservation for release', 1;
                    UPDATE customer.AdmissionCredit SET AvailableMinor = AvailableMinor + @amount
                    WHERE CustomerId = @Customer AND Currency = @currency
                      AND AvailableMinor <= 9223372036854775807 - @amount;
                    IF @@ROWCOUNT <> 1 THROW 51089, 'Credit projection is unavailable for release', 1;
                    INSERT customer.AdmissionReleasePostings
                        (OperationId, PartId, SubmissionId, Currency, AmountMinor, RecordedAt)
                    VALUES (@Operation, @Part, @submission, @currency, @amount, @now);
                END;
                COMMIT;
                SELECT @outcome AS Outcome, CAST(0 AS bit) AS IsReplay;
            END;
            """);

        migrationBuilder.Sql(GuardWithCancellation());
    }

    internal static string GuardWithCancellation()
    {
        const string guardAnchor = "IF NOT EXISTS (SELECT 1 FROM messaging.DispatchOwners WITH (UPDLOCK, HOLDLOCK)";
        var previous = DispatchClaims.GuardDispatchDefinition;
        if (!previous.Contains(guardAnchor, StringComparison.Ordinal))
            throw new InvalidOperationException("Could not locate the dispatch guard.");
        return previous.Replace(guardAnchor, """
            IF EXISTS (SELECT 1 FROM messaging.PartCancellationRequests WHERE PartId = @Part AND Outcome = 0)
                THROW 51086, 'Part is cancelled', 1;

            """ + guardAnchor, StringComparison.Ordinal);
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            IF EXISTS (SELECT 1 FROM messaging.PartCancellationRequests)
                THROW 51089, 'Cancellation evidence must be retained', 1;
            """);
        migrationBuilder.Sql(DispatchClaims.GuardDispatchDefinition);
        migrationBuilder.Sql("""
            DROP PROCEDURE messaging.CancelUnsentPart;
            DROP VIEW customer.AdmissionReleaseLedger;
            DROP TABLE customer.AdmissionReleasePostings;
            DROP TABLE messaging.PartCancellationRequests;
            """);
    }
}
