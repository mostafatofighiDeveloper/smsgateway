using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class DlrCorrelationEffects : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE TABLE integration.ProviderAttemptCorrelations (
                    AttemptId uniqueidentifier NOT NULL CONSTRAINT PK_ProviderAttemptCorrelations PRIMARY KEY,
                    PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                    ProviderAccount varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    ExternalId varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    AcceptedEvidenceId uniqueidentifier NOT NULL,
                    AcceptedAt datetime2(3) NOT NULL,
                    CONSTRAINT UQ_ProviderAttemptCorrelations_External UNIQUE (ProviderAccount, ExternalId),
                    CONSTRAINT UQ_ProviderAttemptCorrelations_Evidence UNIQUE (AcceptedEvidenceId)
                );
                CREATE TABLE integration.DlrSemanticEvents (
                    ProviderAccount varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    ProviderEventId varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    ReceiptId uniqueidentifier NOT NULL REFERENCES integration.InboundReceipts(ReceiptId),
                    AttemptId uniqueidentifier NOT NULL REFERENCES integration.ProviderAttemptCorrelations(AttemptId),
                    PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                    Outcome varchar(16) NOT NULL CONSTRAINT CK_DlrSemanticEvents_Outcome CHECK (Outcome IN ('Delivered','Failed')),
                    RecordedAt datetime2(3) NOT NULL,
                    CONSTRAINT PK_DlrSemanticEvents PRIMARY KEY (ProviderAccount, ProviderEventId),
                    CONSTRAINT UQ_DlrSemanticEvents_Receipt UNIQUE (ReceiptId)
                );
                CREATE TABLE integration.PartDeliveryStates (
                    PartId bigint NOT NULL CONSTRAINT PK_PartDeliveryStates PRIMARY KEY REFERENCES messaging.Parts(Id),
                    Outcome varchar(16) NOT NULL CONSTRAINT CK_PartDeliveryStates_Outcome CHECK (Outcome IN ('Delivered','Failed')),
                    LastReceiptId uniqueidentifier NOT NULL REFERENCES integration.InboundReceipts(ReceiptId),
                    UpdatedAt datetime2(3) NOT NULL
                );
                CREATE TABLE customer.DlrFinancialReviewIntents (
                    PartId bigint NOT NULL CONSTRAINT PK_DlrFinancialReviewIntents PRIMARY KEY REFERENCES messaging.Parts(Id),
                    SourceReceiptId uniqueidentifier NOT NULL CONSTRAINT UQ_DlrFinancialReviewIntents_Receipt UNIQUE REFERENCES integration.InboundReceipts(ReceiptId),
                    AttemptId uniqueidentifier NOT NULL REFERENCES integration.ProviderAttemptCorrelations(AttemptId),
                    Outcome varchar(16) NOT NULL,
                    PolicyState varchar(32) NOT NULL CONSTRAINT DF_DlrFinancialReviewIntents_State DEFAULT 'PendingPolicyReview',
                    CreatedAt datetime2(3) NOT NULL,
                    CONSTRAINT CK_DlrFinancialReviewIntents_State CHECK (PolicyState = 'PendingPolicyReview')
                );
                CREATE TABLE integration.DlrQuarantine (
                    ReceiptId uniqueidentifier NOT NULL REFERENCES integration.InboundReceipts(ReceiptId),
                    PayloadHash binary(32) NOT NULL,
                    RawPayload varbinary(max) NOT NULL,
                    Reason varchar(48) NOT NULL,
                    CreatedAt datetime2(3) NOT NULL,
                    CONSTRAINT PK_DlrQuarantine PRIMARY KEY (ReceiptId, PayloadHash),
                    CONSTRAINT CK_DlrQuarantine_Payload CHECK (DATALENGTH(RawPayload) BETWEEN 1 AND 8192)
                );
                ALTER TABLE integration.InboundReceipts DROP CONSTRAINT CK_InboundReceipts_State;
                ALTER TABLE integration.InboundReceipts ADD CONSTRAINT CK_InboundReceipts_State
                    CHECK (ProcessingState IN ('PendingCorrelation','Quarantined','Linked','Duplicate'));
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP TABLE integration.DlrQuarantine;
                DROP TABLE customer.DlrFinancialReviewIntents;
                DROP TABLE integration.PartDeliveryStates;
                DROP TABLE integration.DlrSemanticEvents;
                DROP TABLE integration.ProviderAttemptCorrelations;
                ALTER TABLE integration.InboundReceipts DROP CONSTRAINT CK_InboundReceipts_State;
                ALTER TABLE integration.InboundReceipts ADD CONSTRAINT CK_InboundReceipts_State
                    CHECK (ProcessingState IN ('PendingCorrelation','Quarantined','Linked'));
                """);
        }
    }
}
