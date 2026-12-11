using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211200000_ProviderFailover")]
public sealed class ProviderFailover : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE messaging.ProviderFailoverRoutes (
                CustomerId bigint NOT NULL REFERENCES customer.Customers(Id),
                SourceProvider varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                TargetProvider varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                TargetProviderId bigint NOT NULL CHECK (TargetProviderId > 0),
                MaxAttemptNo int NOT NULL CHECK (MaxAttemptNo >= 2),
                Enabled bit NOT NULL DEFAULT 0,
                PRIMARY KEY (CustomerId, SourceProvider, TargetProvider),
                CHECK (SourceProvider <> TargetProvider)
            );
            CREATE TABLE messaging.ProviderFailoverDecisions (
                TargetAttemptId uniqueidentifier PRIMARY KEY,
                PartId bigint NOT NULL REFERENCES messaging.Parts(Id),
                TargetAttemptNo int NOT NULL,
                TargetProvider varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                TargetProviderId bigint NOT NULL,
                PriorEvidenceId uniqueidentifier NOT NULL REFERENCES messaging.SubmitResults(ResultEventId),
                OwnerId uniqueidentifier NOT NULL,
                Epoch bigint NOT NULL,
                RecordedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME()
            );
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER messaging.TR_FailoverDecision_Immutable
            ON messaging.ProviderFailoverDecisions INSTEAD OF UPDATE, DELETE AS
                THROW 51020, 'Failover decision evidence is immutable', 1;
            """);
        migrationBuilder.Sql("""
            CREATE FUNCTION messaging.EligibleProviderFailover
                (@Customer bigint, @Part bigint, @Number int, @Provider varchar(128), @ProviderId bigint, @Evidence uniqueidentifier)
            RETURNS TABLE AS RETURN
            SELECT r.ResultEventId
            FROM messaging.SendAttempts a WITH (UPDLOCK, HOLDLOCK)
            JOIN messaging.SubmitResults r ON r.AttemptId = a.AttemptId AND r.Outcome = a.State
            JOIN messaging.DispatchClaims c ON c.AttemptId = a.AttemptId
            JOIN messaging.ProviderFailoverRoutes route WITH (HOLDLOCK)
              ON route.CustomerId = @Customer AND route.SourceProvider = a.ProviderAccount AND route.TargetProvider = @Provider
             AND route.TargetProviderId = @ProviderId AND route.Enabled = 1 AND route.MaxAttemptNo >= @Number
            WHERE a.PartId = @Part AND a.AttemptNo = @Number - 1 AND c.ProviderAccountId <> @ProviderId
              AND r.ResultEventId = @Evidence AND a.State IN ('DefinitiveRejected', 'FailedBeforeSubmit')
              AND NOT EXISTS (SELECT 1 FROM messaging.SendAttempts x WHERE x.PartId = @Part
                   AND (x.AttemptNo >= @Number OR x.State NOT IN ('DefinitiveRejected','FailedBeforeSubmit')));
            """);
        migrationBuilder.Sql("""
            CREATE PROCEDURE messaging.RecordProviderFailover
                @Attempt uniqueidentifier, @Part bigint, @Number int, @Provider varchar(128), @ProviderId bigint,
                @Evidence uniqueidentifier, @Owner uniqueidentifier, @Epoch bigint
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                BEGIN TRANSACTION;
                DECLARE @customer bigint;
                SELECT @customer = s.CustomerId FROM messaging.Parts p WITH (UPDLOCK, HOLDLOCK)
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId WHERE p.Id = @Part;
                IF NOT EXISTS (SELECT 1 FROM messaging.DispatchOwners WITH (UPDLOCK, HOLDLOCK)
                    WHERE CustomerId = @customer AND OwnerId = @Owner AND Epoch = @Epoch)
                    THROW 51081, 'Dispatch owner or epoch is stale', 1;
                IF EXISTS (SELECT 1 FROM messaging.PartCancellationRequests WHERE PartId = @Part AND Outcome = 0)
                    THROW 51086, 'Part is cancelled', 1;
                IF EXISTS (SELECT 1 FROM messaging.ProviderFailoverDecisions WITH (UPDLOCK, HOLDLOCK) WHERE TargetAttemptId = @Attempt)
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM messaging.ProviderFailoverDecisions WHERE TargetAttemptId = @Attempt
                        AND PartId = @Part AND TargetAttemptNo = @Number AND TargetProvider = @Provider
                        AND TargetProviderId = @ProviderId AND PriorEvidenceId = @Evidence AND OwnerId = @Owner AND Epoch = @Epoch)
                        THROW 51088, 'Conflicting failover decision', 1;
                    COMMIT;
                    SELECT CAST(0 AS bit);
                    RETURN;
                END;
                IF NOT EXISTS (SELECT 1 FROM messaging.EligibleProviderFailover(@customer, @Part, @Number, @Provider, @ProviderId, @Evidence))
                    THROW 51097, 'Failover requires definitive nonacceptance and an enabled alternate route', 1;
                INSERT messaging.ProviderFailoverDecisions
                    (TargetAttemptId, PartId, TargetAttemptNo, TargetProvider, TargetProviderId, PriorEvidenceId, OwnerId, Epoch)
                VALUES (@Attempt, @Part, @Number, @Provider, @ProviderId, @Evidence, @Owner, @Epoch);
                COMMIT;
                SELECT CAST(1 AS bit);
            END;
            """);
        migrationBuilder.Sql(GuardWithFailover());
    }

    internal static string GuardWithFailover()
    {
        const string anchor = "DECLARE @now datetime2(3) = SYSUTCDATETIME();";
        var guard = CancelUnsentParts.GuardWithCancellation();
        if (!guard.Contains(anchor, StringComparison.Ordinal)) throw new InvalidOperationException("Dispatch guard anchor missing.");
        return guard.Replace(anchor, """
            IF @Number > 1 AND EXISTS (
                SELECT 1 FROM messaging.SendAttempts a LEFT JOIN messaging.DispatchClaims c ON c.AttemptId = a.AttemptId
                WHERE a.PartId = @Part AND a.AttemptNo = @Number - 1
                AND (a.ProviderAccount <> @Provider COLLATE Latin1_General_100_BIN2
                     OR c.ProviderAccountId IS NULL OR c.ProviderAccountId <> @ProviderId))
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM messaging.ProviderFailoverDecisions d
                    CROSS APPLY messaging.EligibleProviderFailover(@customer, @Part, @Number, @Provider, @ProviderId, d.PriorEvidenceId) e
                    WHERE d.TargetAttemptId = @Attempt AND d.PartId = @Part AND d.TargetAttemptNo = @Number
                      AND d.TargetProvider = @Provider AND d.TargetProviderId = @ProviderId AND d.OwnerId = @Owner AND d.Epoch = @Epoch)
                    THROW 51097, 'A current eligible provider failover decision is required', 1;
            END;
            """ + "\n" + anchor, StringComparison.Ordinal);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("THROW 51097, 'Provider failover enforcement and evidence must be retained', 1;");
}
