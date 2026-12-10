using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class PublicationConfirmation : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE TABLE integration.PublicationConfirmations (
                    EventId uniqueidentifier PRIMARY KEY REFERENCES integration.OutboxEvents(EventId),
                    StreamIncarnation uniqueidentifier NOT NULL,
                    StreamPartition nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    StreamOffset bigint NOT NULL CHECK (StreamOffset >= 0),
                    ConfirmedAt datetime2(3) NOT NULL,
                    CONSTRAINT UQ_Publication_Position UNIQUE (StreamIncarnation, StreamPartition, StreamOffset)
                );
                """);

            migrationBuilder.Sql("""
                CREATE PROCEDURE integration.ConfirmPublication
                    @EventId uniqueidentifier, @StreamIncarnation uniqueidentifier,
                    @StreamPartition nvarchar(128), @StreamOffset bigint
                AS
                BEGIN
                    SET NOCOUNT ON;
                    SET XACT_ABORT ON;
                    IF @@TRANCOUNT <> 0 THROW 51029, 'ConfirmPublication owns its transaction', 1;
                    BEGIN TRY
                        BEGIN TRANSACTION;
                        DECLARE @found uniqueidentifier;
                        SELECT @found = EventId FROM integration.OutboxEvents WITH (UPDLOCK, HOLDLOCK)
                        WHERE EventId = @EventId;
                        IF @found IS NULL THROW 51030, 'Unknown outbox event', 1;
                        IF EXISTS (SELECT 1 FROM integration.PublicationConfirmations WHERE EventId = @EventId)
                        BEGIN
                            IF NOT EXISTS (
                                SELECT 1 FROM integration.PublicationConfirmations
                                WHERE EventId = @EventId AND StreamIncarnation = @StreamIncarnation
                                AND StreamPartition = @StreamPartition AND StreamOffset = @StreamOffset
                            ) THROW 51031, 'Conflicting publication evidence', 1;
                        END
                        ELSE
                        BEGIN
                            DECLARE @now datetime2(3) = SYSUTCDATETIME();
                            INSERT integration.PublicationConfirmations
                                VALUES (@EventId, @StreamIncarnation, @StreamPartition, @StreamOffset, @now);
                            UPDATE integration.OutboxEvents SET PublishedAt = @now WHERE EventId = @EventId;
                        END;
                        COMMIT;
                    END TRY
                    BEGIN CATCH
                        IF XACT_STATE() <> 0 ROLLBACK;
                        THROW;
                    END CATCH;
                END;
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP PROCEDURE integration.ConfirmPublication;
                UPDATE o SET PublishedAt = NULL
                FROM integration.OutboxEvents o JOIN integration.PublicationConfirmations c ON c.EventId = o.EventId;
                DROP TABLE integration.PublicationConfirmations;
                """);
        }
    }
}
