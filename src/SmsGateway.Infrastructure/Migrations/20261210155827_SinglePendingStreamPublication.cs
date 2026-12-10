using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class SinglePendingStreamPublication : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE OR ALTER TRIGGER integration.TR_StreamPublishingIds_SinglePending
                ON integration.StreamPublishingIds AFTER INSERT AS
                BEGIN
                    SET NOCOUNT ON;
                    IF EXISTS (
                        SELECT 1 FROM inserted i
                        JOIN integration.StreamPublishingIds prior WITH (UPDLOCK, HOLDLOCK)
                            ON prior.ProducerName = i.ProducerName AND prior.EventId <> i.EventId
                        JOIN integration.OutboxEvents o ON o.EventId = prior.EventId
                        WHERE o.PublishedAt IS NULL
                    ) THROW 51045, 'Previous producer event is not confirmed in Outbox', 1;
                END;
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("DROP TRIGGER integration.TR_StreamPublishingIds_SinglePending;");
        }
    }
}
