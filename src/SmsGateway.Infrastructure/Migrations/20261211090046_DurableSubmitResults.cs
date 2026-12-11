using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class DurableSubmitResults : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE TABLE messaging.SendAttempts (
                    AttemptId uniqueidentifier NOT NULL CONSTRAINT PK_SendAttempts PRIMARY KEY,
                    PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                    AttemptNo int NOT NULL,
                    ProviderAccount varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    Epoch bigint NOT NULL,
                    State varchar(32) NOT NULL CONSTRAINT DF_SendAttempts_State DEFAULT 'IntentRecorded',
                    IntentRecordedAt datetime2(3) NOT NULL,
                    CONSTRAINT UQ_SendAttempts_PartAttempt UNIQUE (PartId, AttemptNo),
                    CONSTRAINT CK_SendAttempts_Ordinal CHECK (AttemptNo > 0 AND Epoch > 0),
                    CONSTRAINT CK_SendAttempts_State CHECK (State IN ('IntentRecorded','Accepted','DefinitiveRejected','FailedBeforeSubmit','Ambiguous'))
                );
                CREATE TABLE messaging.SubmitResults (
                    ResultEventId uniqueidentifier NOT NULL CONSTRAINT PK_SubmitResults PRIMARY KEY,
                    AttemptId uniqueidentifier NOT NULL REFERENCES messaging.SendAttempts(AttemptId),
                    Outcome varchar(32) NOT NULL,
                    ProviderMessageId varchar(128) COLLATE Latin1_General_100_BIN2 NULL,
                    ResultPayload varbinary(max) NOT NULL,
                    PayloadHash binary(32) NOT NULL,
                    RecordedAt datetime2(3) NOT NULL,
                    CONSTRAINT UQ_SubmitResults_Attempt UNIQUE (AttemptId),
                    CONSTRAINT UQ_SubmitResults_EvidenceAttempt UNIQUE (ResultEventId, AttemptId),
                    CONSTRAINT CK_SubmitResults_Outcome CHECK (Outcome IN ('Accepted','DefinitiveRejected','FailedBeforeSubmit','Ambiguous')),
                    CONSTRAINT CK_SubmitResults_ProviderId CHECK ((Outcome = 'Accepted' AND ProviderMessageId IS NOT NULL AND LEN(ProviderMessageId) > 0)
                        OR (Outcome <> 'Accepted' AND ProviderMessageId IS NULL)),
                    CONSTRAINT CK_SubmitResults_Payload CHECK (DATALENGTH(ResultPayload) BETWEEN 1 AND 16384)
                );
                ALTER TABLE integration.ProviderAttemptCorrelations ADD CONSTRAINT FK_ProviderAttemptCorrelations_AcceptedResult
                    FOREIGN KEY (AcceptedEvidenceId, AttemptId)
                    REFERENCES messaging.SubmitResults(ResultEventId, AttemptId);
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                ALTER TABLE integration.ProviderAttemptCorrelations DROP CONSTRAINT FK_ProviderAttemptCorrelations_AcceptedResult;
                DROP TABLE messaging.SubmitResults;
                DROP TABLE messaging.SendAttempts;
                """);
        }
    }
}
