using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211230000_StoragePhysicalBudget")]
public sealed class StoragePhysicalBudget : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE integration.StreamRelayBudgets ADD PhysicalBudgetReady bit NOT NULL
                CONSTRAINT DF_StreamRelayBudgets_PhysicalBudgetReady DEFAULT 0;
            """);
        migrationBuilder.Sql(AdmitDefinition);
    }

    internal static string AdmitDefinition => BuildAdmitDefinition();

    private static string BuildAdmitDefinition()
    {
        var admit = ReserveAdmissionDrainHeadroom.AdmitDefinition;
        const string join = "ON budget.Incarnation = stream.Incarnation";
        const string freeAttempts = "@freeAttempts = (budget.Capacity - budget.Reserved) / 2";
        if (!admit.Contains(join, StringComparison.Ordinal) || !admit.Contains(freeAttempts, StringComparison.Ordinal))
            throw new InvalidOperationException("The TX01 admission procedure no longer matches the TX14 budget migration.");
        return admit
            .Replace(join, join + """

                    LEFT JOIN integration.StorageCutoverPublisherGrants cutover WITH (HOLDLOCK)
                        ON cutover.DestinationIncarnation = stream.Incarnation
                    """, StringComparison.Ordinal)
            .Replace(freeAttempts, """
                @freeAttempts = CASE
                    WHEN cutover.DestinationIncarnation IS NULL THEN (budget.Capacity - budget.Reserved) / 2
                    WHEN budget.PhysicalBudgetReady = 1 THEN (budget.Capacity - budget.Reserved) / 4
                    ELSE 0 END
                """, StringComparison.Ordinal);
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(ReserveAdmissionDrainHeadroom.AdmitDefinition);
        migrationBuilder.Sql("""
            ALTER TABLE integration.StreamRelayBudgets DROP CONSTRAINT DF_StreamRelayBudgets_PhysicalBudgetReady;
            ALTER TABLE integration.StreamRelayBudgets DROP COLUMN PhysicalBudgetReady;
            """);
    }
}
