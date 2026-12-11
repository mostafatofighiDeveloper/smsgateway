using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211170000_RefundCapturedParts")]
public sealed class RefundCapturedParts : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.RefundPolicies (
                PolicyVersionId bigint PRIMARY KEY REFERENCES customer.SettlementPolicies(PolicyVersionId),
                ReasonCode varchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
                MaxMinorPerPart bigint NOT NULL CHECK (MaxMinorPerPart > 0)
            );
            CREATE TABLE customer.AdmissionRefundPostings (
                OperationId uniqueidentifier PRIMARY KEY,
                CaptureOperationId uniqueidentifier NOT NULL REFERENCES customer.AdmissionCapturePostings(OperationId),
                AmountMinor bigint NOT NULL CHECK (AmountMinor > 0),
                RecordedAt datetime2(3) NOT NULL
            );
            CREATE INDEX IX_Refund_Capture ON customer.AdmissionRefundPostings(CaptureOperationId);
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_RefundPolicy_Immutable ON customer.RefundPolicies
            INSTEAD OF UPDATE, DELETE AS THROW 51020, 'Use a new refund policy version', 1;
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_RefundPosting_Immutable ON customer.AdmissionRefundPostings
            INSTEAD OF UPDATE, DELETE AS THROW 51020, 'Refund evidence is immutable', 1;
            """);
        migrationBuilder.Sql("""
            CREATE VIEW customer.AdmissionRefundLedger AS
            SELECT r.OperationId, c.OperationId AS CaptureOperationId, c.PartId, c.SubmissionId, s.CustomerId,
                   c.Currency, r.RecordedAt, line.AccountKind, line.AmountMinor
            FROM customer.AdmissionRefundPostings r
            JOIN customer.AdmissionCapturePostings c ON c.OperationId = r.CaptureOperationId
            JOIN messaging.Submissions s ON s.Id = c.SubmissionId
            CROSS APPLY (VALUES ('Captured', -r.AmountMinor), ('Available', r.AmountMinor)) line(AccountKind, AmountMinor);
            """);
        migrationBuilder.Sql(RefundDefinition);
    }

    internal const string RefundDefinition = """
            CREATE OR ALTER PROCEDURE messaging.RefundCapturedPart
                @Operation uniqueidentifier, @Customer bigint, @Part bigint, @Amount bigint, @Reason varchar(64)
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                IF @Amount IS NULL OR @Amount <= 0 THROW 51095, 'Refund amount must be positive', 1;
                BEGIN TRANSACTION;
                DECLARE @submission bigint, @capture uniqueidentifier, @held bigint, @cap bigint, @currency char(3);
                SELECT @submission = m.SubmissionId FROM messaging.Parts p WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                WHERE p.Id = @Part AND s.CustomerId = @Customer;
                IF @submission IS NULL THROW 51087, 'Part not found in authorized customer scope', 1;
                SELECT @capture = c.OperationId, @held = c.AmountMinor, @currency = c.Currency, @cap = policy.MaxMinorPerPart
                FROM customer.AdmissionCapturePostings c WITH (UPDLOCK, HOLDLOCK)
                JOIN customer.RefundPolicies policy ON policy.PolicyVersionId = c.PolicyVersionId AND policy.ReasonCode = @Reason
                WHERE c.PartId = @Part AND c.SubmissionId = @submission;
                IF @capture IS NULL THROW 51094, 'Recorded capture and matching refund policy required', 1;

                IF EXISTS (SELECT 1 FROM customer.AdmissionRefundPostings WITH (UPDLOCK, HOLDLOCK) WHERE OperationId = @Operation)
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM customer.AdmissionRefundPostings
                        WHERE OperationId = @Operation AND CaptureOperationId = @capture AND AmountMinor = @Amount)
                        THROW 51088, 'Conflicting refund operation identity', 1;
                    COMMIT;
                    SELECT CAST(0 AS bit);
                    RETURN;
                END;
                DECLARE @refunded decimal(38,0);
                SELECT @refunded = COALESCE(SUM(CONVERT(decimal(38,0), AmountMinor)), 0)
                FROM customer.AdmissionRefundPostings WHERE CaptureOperationId = @capture;
                IF @refunded + @Amount > @held OR @refunded + @Amount > @cap
                    THROW 51095, 'Refund exceeds remaining authorized amount', 1;
                UPDATE customer.AdmissionCredit SET AvailableMinor = AvailableMinor + @Amount
                WHERE CustomerId = @Customer AND Currency = @currency
                  AND AvailableMinor <= 9223372036854775807 - @Amount;
                IF @@ROWCOUNT <> 1 THROW 51089, 'Credit projection is unavailable for refund', 1;
                INSERT customer.AdmissionRefundPostings VALUES (@Operation, @capture, @Amount, SYSUTCDATETIME());
                COMMIT;
                SELECT CAST(1 AS bit);
            END;
            """;

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF EXISTS (SELECT 1 FROM customer.AdmissionRefundPostings) THROW 51095, 'Refund evidence must be retained', 1;
        DROP PROCEDURE messaging.RefundCapturedPart;
        DROP VIEW customer.AdmissionRefundLedger;
        DROP TABLE customer.AdmissionRefundPostings;
        DROP TABLE customer.RefundPolicies;
        """);
}
