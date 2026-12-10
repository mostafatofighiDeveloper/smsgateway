using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class PauseAdmissionForStreamRotation : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                ALTER TABLE integration.AdmissionPublisherRoutes ADD PausedAtUtc datetime2(3) NULL;
                """);
            const string routePredicate = "WHERE route.CustomerId = @CustomerId AND budget.Reserved";
            if (!RouteAdmissionOutbox.AdmitDefinition.Contains(routePredicate, StringComparison.Ordinal))
                throw new InvalidOperationException("The TX01 route predicate is missing from the preceding migration.");
            migrationBuilder.Sql(RouteAdmissionOutbox.AdmitDefinition.Replace(routePredicate,
                "WHERE route.CustomerId = @CustomerId AND route.PausedAtUtc IS NULL AND budget.Reserved",
                StringComparison.Ordinal));
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(RouteAdmissionOutbox.AdmitDefinition);
            migrationBuilder.Sql("ALTER TABLE integration.AdmissionPublisherRoutes DROP COLUMN PausedAtUtc;");
        }
    }
}
