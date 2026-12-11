using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211190000_ScopedRefundRules")]
public sealed class ScopedRefundRules : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.RefundPartScopes (
                PartId bigint PRIMARY KEY REFERENCES messaging.Parts(Id),
                MessageType varchar(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
                TariffId bigint NOT NULL CHECK (TariffId > 0),
                IsSynthetic bit NOT NULL
            );
            CREATE TABLE customer.ScopedRefundRules (
                RuleId uniqueidentifier PRIMARY KEY,
                PolicyVersionId bigint NOT NULL REFERENCES customer.SettlementPolicies(PolicyVersionId),
                CustomerId bigint NOT NULL REFERENCES customer.Customers(Id),
                ProviderAccount varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                MessageType varchar(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
                TariffId bigint NOT NULL CHECK (TariffId > 0),
                ReasonCode varchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
                RefundBasisPoints int NOT NULL CHECK (RefundBasisPoints BETWEEN 1 AND 10000),
                MaxMinorPerPart bigint NOT NULL CHECK (MaxMinorPerPart > 0),
                ValidFrom datetime2(3) NOT NULL,
                ValidUntil datetime2(3) NOT NULL,
                IsSynthetic bit NOT NULL,
                ContractEvidence nvarchar(300) NULL,
                PublishedBy uniqueidentifier NOT NULL,
                PublishedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
                CHECK (ValidUntil > ValidFrom),
                CHECK (IsSynthetic = 1 OR (ContractEvidence IS NOT NULL AND LEN(ContractEvidence) > 0)),
                UNIQUE (PolicyVersionId, CustomerId, ProviderAccount, MessageType, TariffId, ReasonCode, IsSynthetic)
            );
            ALTER TABLE customer.AdmissionRefundPostings ADD RuleId uniqueidentifier NULL REFERENCES customer.ScopedRefundRules(RuleId);
            CREATE TABLE customer.RefundReviews (
                PartId bigint PRIMARY KEY REFERENCES messaging.Parts(Id),
                SourceReceiptId uniqueidentifier NOT NULL REFERENCES integration.InboundReceipts(ReceiptId),
                RecordedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME()
            );
            """);
        migrationBuilder.Sql("""
            CREATE FUNCTION customer.MatchRefundRule(@Part bigint, @Reason varchar(64), @At datetime2(3))
            RETURNS TABLE AS RETURN
            SELECT cfg.RuleId,
                   CONVERT(bigint, FLOOR(CONVERT(decimal(38,0), c.AmountMinor) * cfg.RefundBasisPoints / 10000)) AS EligibleMinor,
                   cfg.MaxMinorPerPart
            FROM customer.AdmissionCapturePostings c
            JOIN messaging.Submissions s ON s.Id = c.SubmissionId
            JOIN messaging.SubmitResults r ON r.ResultEventId = c.EvidenceId AND r.Outcome = 'Accepted'
            JOIN messaging.SendAttempts a ON a.AttemptId = r.AttemptId AND a.State = 'Accepted' AND a.PartId = c.PartId
            JOIN customer.RefundPartScopes scope ON scope.PartId = c.PartId
            JOIN customer.ScopedRefundRules cfg ON cfg.PolicyVersionId = c.PolicyVersionId AND cfg.CustomerId = s.CustomerId
                AND cfg.ProviderAccount = a.ProviderAccount AND cfg.MessageType = scope.MessageType AND cfg.TariffId = scope.TariffId
                AND cfg.ReasonCode = @Reason AND cfg.IsSynthetic = scope.IsSynthetic
            WHERE c.PartId = @Part AND @At >= cfg.ValidFrom AND @At < cfg.ValidUntil;
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_RefundReviews_FromDelivery ON customer.DlrFinancialReviewIntents AFTER INSERT AS
            INSERT customer.RefundReviews(PartId, SourceReceiptId)
            SELECT PartId, SourceReceiptId FROM inserted WHERE Outcome = 'Failed';
            """);
        migrationBuilder.Sql("""
            INSERT customer.RefundReviews(PartId, SourceReceiptId)
            SELECT PartId, SourceReceiptId FROM customer.DlrFinancialReviewIntents WHERE Outcome = 'Failed';
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_ScopedRefundRules_Immutable ON customer.ScopedRefundRules
            INSTEAD OF UPDATE, DELETE AS THROW 51020, 'Use a new policy version', 1;
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER customer.TR_RefundPartScopes_Immutable ON customer.RefundPartScopes
            INSTEAD OF UPDATE, DELETE AS THROW 51020, 'Refund scope snapshot is immutable', 1;
            """);
        var decision = RefundApproval.DecisionDefinition;
        var start = decision.IndexOf("IF NOT EXISTS (", StringComparison.Ordinal);
        var end = decision.IndexOf("SELECT @requester", start, StringComparison.Ordinal);
        migrationBuilder.Sql(decision[..start] + """
            IF NOT EXISTS (SELECT 1 FROM customer.MatchRefundRule(@Part, @Reason, SYSUTCDATETIME()))
                THROW 51094, 'Recorded capture and active scoped refund rule required', 1;

            """ + decision[end..]);
        var refund = RefundApproval.ApprovedRefundDefinition;
        const string join = "JOIN customer.RefundPolicies policy ON policy.PolicyVersionId = c.PolicyVersionId AND policy.ReasonCode = @Reason";
        const string posting = "INSERT customer.AdmissionRefundPostings VALUES (@Operation, @capture, @Amount, SYSUTCDATETIME());";
        if (!refund.Contains(join, StringComparison.Ordinal) || !refund.Contains(posting, StringComparison.Ordinal))
            throw new InvalidOperationException("Unexpected legacy refund SQL.");
        migrationBuilder.Sql(refund
            .Replace(", @cap = policy.MaxMinorPerPart", "", StringComparison.Ordinal)
            .Replace(join, "", StringComparison.Ordinal)
            .Replace("DECLARE @refunded decimal(38,0);", """
                DECLARE @rule uniqueidentifier, @eligible bigint;
                SELECT @rule = RuleId, @cap = MaxMinorPerPart, @eligible = EligibleMinor
                FROM customer.MatchRefundRule(@Part, @Reason, SYSUTCDATETIME());
                IF @rule IS NULL THROW 51094, 'Active scoped refund rule required', 1;
                DECLARE @refunded decimal(38,0);
                """, StringComparison.Ordinal)
            .Replace("@refunded + @Amount > @held", "@refunded + @Amount > @eligible", StringComparison.Ordinal)
            .Replace(posting, """
                INSERT customer.AdmissionRefundPostings (OperationId, CaptureOperationId, AmountMinor, RecordedAt, RuleId)
                VALUES (@Operation, @capture, @Amount, SYSUTCDATETIME(), @rule);
                """, StringComparison.Ordinal));
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("THROW 51096, 'Scoped refund policy and evidence must be retained', 1;");
}
