using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class StreamProducerBinding : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(ProcedureSql(requireStream: true));
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql(ProcedureSql(requireStream: false));
        }

        private static string ProcedureSql(bool requireStream) => $"""
            CREATE OR ALTER PROCEDURE integration.AllocatePublishingId
                @EventId uniqueidentifier, @ProducerName nvarchar(128)
                {(requireStream ? ", @StreamName nvarchar(128)" : "")}
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                IF @@TRANCOUNT <> 0 THROW 51040, 'Allocator owns transaction', 1;
                BEGIN TRY
                    BEGIN TRANSACTION;
                    {(requireStream ? "IF NOT EXISTS (SELECT 1 FROM integration.StreamProducers WITH (UPDLOCK, HOLDLOCK) WHERE ProducerName = @ProducerName AND StreamName = @StreamName) THROW 51044, 'Producer stream mismatch', 1;" : "")}
                    DECLARE @previousName nvarchar(128), @id bigint;
                    SELECT @previousName = ProducerName, @id = PublishingId
                    FROM integration.StreamPublishingIds WITH (UPDLOCK, HOLDLOCK) WHERE EventId = @EventId;
                    IF @id IS NOT NULL
                    BEGIN
                        IF @previousName <> @ProducerName THROW 51041, 'Producer changed for event', 1;
                        COMMIT;
                        SELECT @id AS PublishingId;
                        RETURN;
                    END;
                    IF NOT EXISTS (SELECT 1 FROM integration.OutboxEvents WHERE EventId = @EventId)
                        THROW 51042, 'Unknown event', 1;
                    DECLARE @allocated TABLE (PublishingId bigint);
                    UPDATE integration.StreamProducers WITH (UPDLOCK, HOLDLOCK)
                        SET NextPublishingId = NextPublishingId + 1
                        OUTPUT deleted.NextPublishingId INTO @allocated
                        WHERE ProducerName = @ProducerName AND NextPublishingId < 9223372036854775807;
                    IF @@ROWCOUNT <> 1 THROW 51043, 'Unknown or exhausted producer', 1;
                    SELECT @id = PublishingId FROM @allocated;
                    INSERT integration.StreamPublishingIds VALUES (@EventId, @ProducerName, @id, SYSUTCDATETIME());
                    COMMIT;
                    SELECT @id AS PublishingId;
                END TRY
                BEGIN CATCH
                    IF XACT_STATE() <> 0 ROLLBACK;
                    THROW;
                END CATCH;
            END;
            """;
    }
}
