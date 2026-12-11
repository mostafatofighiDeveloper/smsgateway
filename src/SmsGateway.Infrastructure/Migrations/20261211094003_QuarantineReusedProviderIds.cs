using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class QuarantineReusedProviderIds : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                ALTER TABLE integration.ProviderAttemptCorrelations
                    DROP CONSTRAINT UQ_ProviderAttemptCorrelations_External;
                CREATE INDEX IX_ProviderAttemptCorrelations_ProviderExternal
                    ON integration.ProviderAttemptCorrelations (ProviderAccount, ExternalId);
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP INDEX IX_ProviderAttemptCorrelations_ProviderExternal
                    ON integration.ProviderAttemptCorrelations;
                ALTER TABLE integration.ProviderAttemptCorrelations
                    ADD CONSTRAINT UQ_ProviderAttemptCorrelations_External UNIQUE (ProviderAccount, ExternalId);
                """);
        }
    }
}
