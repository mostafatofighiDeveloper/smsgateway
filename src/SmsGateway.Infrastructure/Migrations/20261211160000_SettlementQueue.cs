using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211160000_SettlementQueue")]
public sealed class SettlementQueue : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.AutomaticSettlementPolicies (
                PolicyVersionId bigint PRIMARY KEY REFERENCES customer.SettlementPolicies(PolicyVersionId)
            );
            CREATE TABLE customer.SettlementJobs (
                EvidenceId uniqueidentifier PRIMARY KEY REFERENCES messaging.SubmitResults(ResultEventId),
                NextAttemptAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
                CompletedAt datetime2(3) NULL
            );
            CREATE INDEX IX_SettlementJobs_Pending ON customer.SettlementJobs(NextAttemptAt, EvidenceId)
                WHERE CompletedAt IS NULL;
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER messaging.TR_SubmitResults_EnqueueSettlement ON messaging.SubmitResults AFTER INSERT AS
            INSERT customer.SettlementJobs(EvidenceId)
            SELECT ResultEventId FROM inserted WHERE Outcome = 'Accepted';
            """);
        migrationBuilder.Sql("""
            INSERT customer.SettlementJobs(EvidenceId)
            SELECT r.ResultEventId FROM messaging.SubmitResults r
            WHERE r.Outcome = 'Accepted' AND NOT EXISTS
                (SELECT 1 FROM customer.SettlementJobs j WHERE j.EvidenceId = r.ResultEventId);
            """);
        migrationBuilder.Sql(CaptureAcceptedParts.CaptureDefinition
            .Replace("@Evidence uniqueidentifier", "@Evidence uniqueidentifier, @Automatic bit = 0", StringComparison.Ordinal)
            .Replace("INSERT customer.AdmissionCapturePostings VALUES", """
                IF @Automatic = 1 AND NOT EXISTS (SELECT 1 FROM customer.AutomaticSettlementPolicies WITH (HOLDLOCK)
                    WHERE PolicyVersionId = @policy)
                    THROW 51092, 'Automatic settlement is disabled for this policy', 1;
                INSERT customer.AdmissionCapturePostings VALUES
                """, StringComparison.Ordinal));
    }

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF EXISTS (SELECT 1 FROM customer.SettlementJobs)
            THROW 51093, 'Settlement queue evidence must be retained', 1;
        DROP TRIGGER messaging.TR_SubmitResults_EnqueueSettlement;
        DROP TABLE customer.SettlementJobs;
        DROP TABLE customer.AutomaticSettlementPolicies;
        """);
}
