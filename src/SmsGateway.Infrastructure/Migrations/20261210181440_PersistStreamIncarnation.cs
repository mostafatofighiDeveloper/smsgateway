using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class PersistStreamIncarnation : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE TABLE integration.StreamIncarnations (
                    ProducerName nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY
                        REFERENCES integration.StreamPublisherAuthorities(ProducerName),
                    Incarnation uniqueidentifier NOT NULL UNIQUE
                        CHECK (Incarnation <> '00000000-0000-0000-0000-000000000000'),
                    RegisteredAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME()
                );
                """);
        }
        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("DROP TABLE integration.StreamIncarnations;");
        }
    }
}
