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
            migrationBuilder.Sql(AdmitDefinition);
        }

        internal static string AdmitDefinition => RouteAdmissionOutbox.AdmitDefinition.Replace(
            "WHERE route.CustomerId = @CustomerId AND budget.Reserved",
            "WHERE route.CustomerId = @CustomerId AND route.PausedAtUtc IS NULL AND budget.Reserved",
            StringComparison.Ordinal);

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(RouteAdmissionOutbox.AdmitDefinition);
            migrationBuilder.Sql("ALTER TABLE integration.AdmissionPublisherRoutes DROP COLUMN PausedAtUtc;");
        }
    }
}
