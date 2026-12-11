using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211180000_RefundApproval")]
public sealed class RefundApproval : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.RefundRequests (
                OperationId uniqueidentifier PRIMARY KEY,
                PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                AmountMinor bigint NOT NULL CHECK (AmountMinor > 0),
                ReasonCode varchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
                RequestedBy uniqueidentifier NOT NULL,
                RequestedAt datetime2(3) NOT NULL
            );
            CREATE TABLE customer.RefundApprovals (
                OperationId uniqueidentifier PRIMARY KEY REFERENCES customer.RefundRequests(OperationId),
                ApprovedBy uniqueidentifier NOT NULL,
                ApprovedAt datetime2(3) NOT NULL
            );
            """);
        migrationBuilder.Sql(DecisionDefinition);
        migrationBuilder.Sql(ApprovedRefundDefinition);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_RefundRequests_Immutable ON customer.RefundRequests
            INSTEAD OF UPDATE, DELETE AS THROW 51020, 'Refund request evidence is immutable', 1;
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_RefundApprovals_Immutable ON customer.RefundApprovals
            INSTEAD OF UPDATE, DELETE AS THROW 51020, 'Refund approval evidence is immutable', 1;
            """);
    }

    internal const string DecisionDefinition = """
            CREATE OR ALTER PROCEDURE messaging.RecordRefundDecision
                @Operation uniqueidentifier, @Customer bigint, @Part bigint, @Amount bigint,
                @Reason varchar(64), @Actor uniqueidentifier, @Approve bit
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;
                DECLARE @scope bigint, @requester uniqueidentifier;
                SELECT @scope = s.CustomerId FROM messaging.Parts p WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                WHERE p.Id = @Part AND s.CustomerId = @Customer;
                IF @scope IS NULL THROW 51087, 'Part not found in authorized customer scope', 1;
                IF NOT EXISTS (
                    SELECT 1 FROM customer.AdmissionCapturePostings c
                    JOIN customer.RefundPolicies v ON v.PolicyVersionId = c.PolicyVersionId
                    WHERE c.PartId = @Part AND v.ReasonCode = @Reason)
                    THROW 51094, 'Recorded capture and matching refund policy required', 1;
                SELECT @requester = RequestedBy FROM customer.RefundRequests WITH (UPDLOCK, HOLDLOCK)
                WHERE OperationId = @Operation;
                IF @requester IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM customer.RefundRequests WHERE OperationId = @Operation AND PartId = @Part
                    AND AmountMinor = @Amount AND ReasonCode = @Reason)
                    THROW 51088, 'Conflicting refund request identity', 1;

                IF @Approve = 0
                BEGIN
                    IF @requester IS NULL
                        INSERT customer.RefundRequests VALUES (@Operation, @Part, @Amount, @Reason, @Actor, SYSUTCDATETIME());
                    ELSE IF @requester <> @Actor THROW 51096, 'Refund requester does not match', 1;
                END
                ELSE
                BEGIN
                    IF @requester IS NULL OR @requester = @Actor
                        THROW 51096, 'A different actor must approve the existing refund request', 1;
                    IF NOT EXISTS (SELECT 1 FROM customer.RefundApprovals WHERE OperationId = @Operation)
                        INSERT customer.RefundApprovals VALUES (@Operation, @Actor, SYSUTCDATETIME());
                    ELSE IF NOT EXISTS (SELECT 1 FROM customer.RefundApprovals WHERE OperationId = @Operation AND ApprovedBy = @Actor)
                        THROW 51096, 'Refund approver does not match', 1;
                END;
                COMMIT;
            END;
            """;

    internal static string ApprovedRefundDefinition => RefundCapturedParts.RefundDefinition.Replace(
            "DECLARE @refunded decimal(38,0);", """
            IF NOT EXISTS (
                SELECT 1 FROM customer.RefundRequests q JOIN customer.RefundApprovals a ON a.OperationId = q.OperationId
                WHERE q.OperationId = @Operation AND q.PartId = @Part AND q.AmountMinor = @Amount
                  AND q.ReasonCode = @Reason AND q.RequestedBy <> a.ApprovedBy)
                THROW 51096, 'An independent approval for this exact refund is required', 1;
            DECLARE @refunded decimal(38,0);
            """, StringComparison.Ordinal);

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("THROW 51096, 'Refund approval enforcement and evidence must be retained', 1;");
}
