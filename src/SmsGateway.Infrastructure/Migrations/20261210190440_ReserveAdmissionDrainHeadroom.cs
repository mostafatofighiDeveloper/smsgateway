using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class ReserveAdmissionDrainHeadroom : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                ALTER TABLE integration.StreamRelayBudgets ADD ReplayAllowance int NOT NULL
                    CONSTRAINT DF_StreamRelayBudgets_ReplayAllowance DEFAULT 1
                    CONSTRAINT CK_StreamRelayBudgets_ReplayAllowance CHECK (ReplayAllowance BETWEEN 0 AND 4999);
                """);

            migrationBuilder.Sql(AdmitDefinition);
        }

        internal static string AdmitDefinition => BuildAdmitDefinition();

        private static string BuildAdmitDefinition()
        {
            var previous = PauseAdmissionForStreamRotation.AdmitDefinition;
            const string budgetJoin = "JOIN integration.StreamRelayBudgets budget WITH (HOLDLOCK)";
            const string routeSelection = "SELECT @producer = route.ProducerName";
            const string rejection = "IF @producer IS NULL THROW 51058, 'No usable admission publication route', 1;";
            if (!previous.Contains(budgetJoin, StringComparison.Ordinal)
                || !previous.Contains(routeSelection, StringComparison.Ordinal)
                || !previous.Contains(rejection, StringComparison.Ordinal))
                throw new InvalidOperationException("The previous TX01 route definition is incompatible with the capacity admission guard.");

            return previous
                .Replace(budgetJoin, "JOIN integration.StreamRelayBudgets budget WITH (UPDLOCK, HOLDLOCK)", StringComparison.Ordinal)
                .Replace(routeSelection, """
                    DECLARE @freeAttempts bigint, @replayAllowance bigint;
                    SELECT @producer = route.ProducerName,
                        @freeAttempts = (budget.Capacity - budget.Reserved) / 2,
                        @replayAllowance = budget.ReplayAllowance
                    """, StringComparison.Ordinal)
                .Replace(rejection, rejection + "\n" + """
                    DECLARE @pending bigint;
                    SELECT @pending = COUNT_BIG(*)
                    FROM integration.StreamRelayAssignments a WITH (HOLDLOCK)
                    JOIN integration.OutboxEvents o WITH (HOLDLOCK) ON o.EventId = a.EventId
                    WHERE a.ProducerName = @producer AND o.PublishedAt IS NULL;
                    IF @freeAttempts - @replayAllowance <= @pending
                        THROW 51058, 'Publication capacity is reserved for pending events and replay', 1;
                    """, StringComparison.Ordinal);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(PauseAdmissionForStreamRotation.AdmitDefinition);
            migrationBuilder.Sql("""
                ALTER TABLE integration.StreamRelayBudgets DROP CONSTRAINT CK_StreamRelayBudgets_ReplayAllowance,
                    DF_StreamRelayBudgets_ReplayAllowance;
                ALTER TABLE integration.StreamRelayBudgets DROP COLUMN ReplayAllowance;
                """);
        }
    }
}
