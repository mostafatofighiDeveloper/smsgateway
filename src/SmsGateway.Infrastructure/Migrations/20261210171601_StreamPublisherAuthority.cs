using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class StreamPublisherAuthority : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                ALTER TABLE integration.StreamProducers ADD CONSTRAINT UQ_StreamProducers_NameStream
                    UNIQUE (ProducerName, StreamName);

                CREATE TABLE integration.StreamPublisherAuthorities (
                    ProducerName nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL PRIMARY KEY,
                    StreamName nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    VirtualHost nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                    ScopeId uniqueidentifier NOT NULL UNIQUE CHECK (ScopeId <> '00000000-0000-0000-0000-000000000000'),
                    Generation bigint NOT NULL CHECK (Generation > 0),
                    CONSTRAINT UQ_StreamPublisherAuthorities_VHostStream UNIQUE (VirtualHost, StreamName),
                    CONSTRAINT FK_StreamPublisherAuthorities_ProducerBinding FOREIGN KEY (ProducerName, StreamName)
                        REFERENCES integration.StreamProducers(ProducerName, StreamName)
                );

                CREATE TABLE integration.StreamPublisherHandoffs (
                    OperationId uniqueidentifier NOT NULL PRIMARY KEY
                        CHECK (OperationId <> '00000000-0000-0000-0000-000000000000'),
                    ProducerName nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL
                        REFERENCES integration.StreamPublisherAuthorities(ProducerName),
                    FromGeneration bigint NOT NULL CHECK (FromGeneration BETWEEN 1 AND 9223372036854775806),
                    StartedAt datetime2(3) NOT NULL,
                    CompletedAt datetime2(3) NULL,
                    BrokerNode nvarchar(256) NULL,
                    CONSTRAINT UQ_StreamPublisherHandoffs_Generation UNIQUE (ProducerName, FromGeneration),
                    CONSTRAINT CK_StreamPublisherHandoffs_Evidence CHECK (
                        (CompletedAt IS NULL AND BrokerNode IS NULL) OR
                        (CompletedAt IS NOT NULL AND BrokerNode IS NOT NULL AND LEN(BrokerNode) > 0)
                    )
                );
                CREATE UNIQUE INDEX UX_StreamPublisherHandoffs_Pending ON integration.StreamPublisherHandoffs(ProducerName)
                    WHERE CompletedAt IS NULL;
                """);

            migrationBuilder.Sql("""
                CREATE PROCEDURE integration.BeginStreamPublisherHandoff
                    @ProducerName nvarchar(128), @OperationId uniqueidentifier, @FromGeneration bigint
                AS
                BEGIN
                    SET NOCOUNT ON;
                    SET XACT_ABORT ON;
                    IF @@TRANCOUNT <> 0 THROW 51050, 'Handoff owns its transaction', 1;
                    BEGIN TRY
                        BEGIN TRANSACTION;
                        DECLARE @scope uniqueidentifier, @vhost nvarchar(128), @stream nvarchar(128),
                            @generation bigint, @priorGeneration bigint, @completed datetime2(3), @state int;
                        SELECT @scope = ScopeId, @vhost = VirtualHost, @stream = StreamName, @generation = Generation
                        FROM integration.StreamPublisherAuthorities WITH (UPDLOCK, HOLDLOCK)
                        WHERE ProducerName = @ProducerName;
                        IF @scope IS NULL THROW 51051, 'Publisher authority does not exist', 1;

                        SELECT @priorGeneration = FromGeneration, @completed = CompletedAt
                        FROM integration.StreamPublisherHandoffs
                        WHERE OperationId = @OperationId AND ProducerName = @ProducerName;
                        IF @priorGeneration IS NOT NULL
                        BEGIN
                            IF @priorGeneration <> @FromGeneration THROW 51052, 'Handoff generation changed on replay', 1;
                            SET @state = CASE WHEN @completed IS NULL THEN 1 ELSE 2 END;
                        END
                        ELSE
                        BEGIN
                            IF @FromGeneration <> @generation OR @generation = 9223372036854775807
                                THROW 51052, 'Publisher generation is stale or exhausted', 1;
                            IF EXISTS (
                                SELECT 1 FROM integration.StreamPublisherHandoffs
                                WHERE ProducerName = @ProducerName AND CompletedAt IS NULL
                            ) THROW 51053, 'Another publisher handoff is pending', 1;
                            INSERT integration.StreamPublisherHandoffs (OperationId, ProducerName, FromGeneration, StartedAt)
                            VALUES (@OperationId, @ProducerName, @FromGeneration, SYSUTCDATETIME());
                            SET @state = 0;
                        END;
                        COMMIT;
                        SELECT @scope, @vhost, @stream, @state;
                    END TRY
                    BEGIN CATCH
                        IF XACT_STATE() <> 0 ROLLBACK;
                        THROW;
                    END CATCH;
                END;
                """);

            migrationBuilder.Sql("""
                CREATE PROCEDURE integration.CompleteStreamPublisherHandoff
                    @ProducerName nvarchar(128), @OperationId uniqueidentifier, @BrokerNode nvarchar(256)
                AS
                BEGIN
                    SET NOCOUNT ON;
                    SET XACT_ABORT ON;
                    IF @@TRANCOUNT <> 0 THROW 51050, 'Handoff owns its transaction', 1;
                    BEGIN TRY
                        BEGIN TRANSACTION;
                        DECLARE @generation bigint, @priorGeneration bigint;
                        SELECT @generation = Generation
                        FROM integration.StreamPublisherAuthorities WITH (UPDLOCK, HOLDLOCK)
                        WHERE ProducerName = @ProducerName;
                        SELECT @priorGeneration = FromGeneration
                        FROM integration.StreamPublisherHandoffs
                        WHERE OperationId = @OperationId AND ProducerName = @ProducerName AND CompletedAt IS NULL;
                        IF @priorGeneration IS NULL OR @generation <> @priorGeneration
                            THROW 51054, 'No matching pending publisher handoff', 1;
                        IF @BrokerNode IS NULL OR LEN(@BrokerNode) = 0
                            THROW 51055, 'Broker evidence is required', 1;

                        UPDATE integration.StreamPublisherHandoffs
                        SET CompletedAt = SYSUTCDATETIME(), BrokerNode = @BrokerNode
                        WHERE OperationId = @OperationId;
                        UPDATE integration.StreamPublisherAuthorities SET Generation = @generation + 1
                        WHERE ProducerName = @ProducerName;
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
                DROP PROCEDURE integration.CompleteStreamPublisherHandoff;
                DROP PROCEDURE integration.BeginStreamPublisherHandoff;
                DROP TABLE integration.StreamPublisherHandoffs;
                DROP TABLE integration.StreamPublisherAuthorities;
                ALTER TABLE integration.StreamProducers DROP CONSTRAINT UQ_StreamProducers_NameStream;
                """);
        }
    }
}
