using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class ScopeAndBudgetStreamRelay : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE TABLE integration.StreamRelayAssignments (
                    EventId uniqueidentifier NOT NULL PRIMARY KEY REFERENCES integration.OutboxEvents(EventId),
                    ProducerName nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL
                        REFERENCES integration.StreamPublisherAuthorities(ProducerName)
                );
                CREATE INDEX IX_StreamRelayAssignments_Producer ON integration.StreamRelayAssignments(ProducerName, EventId);
                CREATE TABLE integration.StreamRelayBudgets (
                    Incarnation uniqueidentifier NOT NULL PRIMARY KEY REFERENCES integration.StreamIncarnations(Incarnation),
                    Capacity int NOT NULL CHECK (Capacity BETWEEN 3 AND 10000),
                    Reserved int NOT NULL DEFAULT 1,
                    CONSTRAINT CK_StreamRelayBudgets_Reserved CHECK (Reserved BETWEEN 1 AND Capacity)
                );
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP TABLE integration.StreamRelayBudgets;
                DROP TABLE integration.StreamRelayAssignments;
                """);
        }
    }
}
