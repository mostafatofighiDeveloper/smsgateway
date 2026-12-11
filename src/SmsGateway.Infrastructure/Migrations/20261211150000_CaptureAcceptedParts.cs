using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211150000_CaptureAcceptedParts")]
public sealed class CaptureAcceptedParts : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.SettlementPolicies (
                PolicyVersionId bigint PRIMARY KEY CHECK (PolicyVersionId > 0),
                CaptureOn varchar(16) NOT NULL CHECK (CaptureOn = 'Accepted')
            );
            CREATE TABLE customer.AdmissionCapturePostings (
                OperationId uniqueidentifier PRIMARY KEY,
                PartId bigint NOT NULL UNIQUE REFERENCES messaging.Parts(Id),
                SubmissionId bigint NOT NULL REFERENCES messaging.AdmissionReservations(SubmissionId),
                EvidenceId uniqueidentifier NOT NULL UNIQUE REFERENCES messaging.SubmitResults(ResultEventId),
                PolicyVersionId bigint NOT NULL REFERENCES customer.SettlementPolicies(PolicyVersionId),
                Currency char(3) NOT NULL,
                AmountMinor bigint NOT NULL CHECK (AmountMinor > 0),
                RecordedAt datetime2(3) NOT NULL
            );
            CREATE INDEX IX_Capture_Submission ON customer.AdmissionCapturePostings(SubmissionId);
            """);
        migrationBuilder.Sql("""
            CREATE VIEW customer.AdmissionCaptureLedger AS
            SELECT p.OperationId, p.PartId, p.SubmissionId, s.CustomerId, p.Currency, p.RecordedAt, line.AccountKind, line.AmountMinor
            FROM customer.AdmissionCapturePostings p JOIN messaging.Submissions s ON s.Id = p.SubmissionId
            CROSS APPLY (VALUES ('Held', -p.AmountMinor), ('Captured', p.AmountMinor)) line(AccountKind, AmountMinor);
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_Capture_Immutable ON customer.AdmissionCapturePostings INSTEAD OF UPDATE, DELETE AS
                THROW 51020, 'Capture evidence is immutable', 1;
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_SettlementPolicy_Immutable ON customer.SettlementPolicies INSTEAD OF UPDATE, DELETE AS
                THROW 51020, 'Use a new settlement policy version', 1;
            """);
        migrationBuilder.Sql(CaptureDefinition);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_Release_RejectCaptured
            ON customer.AdmissionReleasePostings AFTER INSERT AS
            BEGIN
                IF EXISTS (SELECT 1 FROM inserted i JOIN customer.AdmissionCapturePostings c ON c.PartId = i.PartId)
                    THROW 51090, 'Captured parts cannot be released', 1;
                IF EXISTS (SELECT 1 FROM inserted i JOIN customer.AdmissionHoldPostings h ON h.SubmissionId = i.SubmissionId
                    WHERE h.AmountMinor <
                        (SELECT SUM(CONVERT(decimal(38,0), r.AmountMinor)) FROM customer.AdmissionReleasePostings r WHERE r.SubmissionId = i.SubmissionId)
                        + COALESCE((SELECT SUM(CONVERT(decimal(38,0), c.AmountMinor)) FROM customer.AdmissionCapturePostings c WHERE c.SubmissionId = i.SubmissionId), 0))
                    THROW 51092, 'Release exceeds remaining hold', 1;
            END;
            """);
    }

    internal const string CaptureDefinition = """
            CREATE OR ALTER PROCEDURE messaging.CaptureAcceptedPart
                @Operation uniqueidentifier, @Customer bigint, @Part bigint, @Evidence uniqueidentifier
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;
                DECLARE @submission bigint;
                SELECT @submission = m.SubmissionId FROM messaging.Parts p WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                WHERE p.Id = @Part AND s.CustomerId = @Customer;
                IF @submission IS NULL THROW 51087, 'Part not found in authorized customer scope', 1;
                IF EXISTS (SELECT 1 FROM customer.AdmissionCapturePostings WITH (UPDLOCK, HOLDLOCK) WHERE OperationId = @Operation)
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM customer.AdmissionCapturePostings
                        WHERE OperationId = @Operation AND PartId = @Part AND EvidenceId = @Evidence)
                        THROW 51088, 'Conflicting capture operation identity', 1;
                    COMMIT;
                    SELECT CAST(0 AS bit);
                    RETURN;
                END;
                IF EXISTS (SELECT 1 FROM customer.AdmissionReleasePostings WHERE PartId = @Part)
                    OR EXISTS (SELECT 1 FROM messaging.PartCancellationRequests WHERE PartId = @Part AND Outcome = 0)
                    OR EXISTS (SELECT 1 FROM customer.AdmissionCapturePostings WHERE PartId = @Part)
                    THROW 51090, 'Part already settled or cancelled', 1;
                IF NOT EXISTS (SELECT 1 FROM messaging.SendAttempts a WITH (UPDLOCK, HOLDLOCK)
                    JOIN messaging.SubmitResults r ON r.AttemptId = a.AttemptId
                    WHERE a.PartId = @Part AND a.State = 'Accepted' AND r.Outcome = 'Accepted' AND r.ResultEventId = @Evidence)
                    THROW 51091, 'Durable acceptance evidence is required', 1;

                DECLARE @amount bigint, @held bigint, @currency char(3), @policy bigint, @used decimal(38,0);
                SELECT @amount = r.UnitPriceMinor, @currency = h.Currency, @held = h.AmountMinor, @policy = r.PolicyVersionId
                FROM messaging.AdmissionReservations r WITH (UPDLOCK, HOLDLOCK)
                JOIN customer.AdmissionHoldPostings h
                    ON h.SubmissionId = r.SubmissionId AND h.Currency = r.Currency AND h.AmountMinor = r.TotalMinor
                JOIN customer.SettlementPolicies sp ON sp.PolicyVersionId = r.PolicyVersionId AND sp.CaptureOn = 'Accepted'
                WHERE r.SubmissionId = @submission AND r.TotalMinor = CONVERT(decimal(38,0), r.UnitPriceMinor) *
                    (SELECT COUNT_BIG(*) FROM messaging.Parts p JOIN messaging.Messages m ON m.Id = p.MessageId
                     WHERE m.SubmissionId = @submission);
                SELECT @used = COALESCE(SUM(amount), 0) FROM (
                    SELECT CONVERT(decimal(38,0), AmountMinor) AS amount FROM customer.AdmissionCapturePostings WHERE SubmissionId = @submission
                    UNION ALL
                    SELECT CONVERT(decimal(38,0), AmountMinor) FROM customer.AdmissionReleasePostings WHERE SubmissionId = @submission
                ) postings;
                IF @amount IS NULL OR @used + @amount > @held THROW 51092, 'Settlement policy or remaining hold unavailable', 1;
                INSERT customer.AdmissionCapturePostings VALUES
                    (@Operation, @Part, @submission, @Evidence, @policy, @currency, @amount, SYSUTCDATETIME());
                COMMIT;
                SELECT CAST(1 AS bit);
            END;
            """;

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF EXISTS (SELECT 1 FROM customer.AdmissionCapturePostings)
            THROW 51092, 'Capture postings must be retained', 1;
        DROP TRIGGER customer.TR_Release_RejectCaptured;
        DROP PROCEDURE messaging.CaptureAcceptedPart;
        DROP VIEW customer.AdmissionCaptureLedger;
        DROP TABLE customer.AdmissionCapturePostings;
        DROP TABLE customer.SettlementPolicies;
        """);
}
