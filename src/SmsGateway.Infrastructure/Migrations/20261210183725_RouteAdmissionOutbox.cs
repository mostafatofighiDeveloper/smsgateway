using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations;

public partial class RouteAdmissionOutbox : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE integration.AdmissionPublisherRoutes (
                CustomerId bigint NOT NULL PRIMARY KEY REFERENCES customer.Customers(Id),
                ProducerName nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL
                    REFERENCES integration.StreamPublisherAuthorities(ProducerName)
            );
            """);
        migrationBuilder.Sql(AdmitDefinition);
    }

    internal const string AdmitDefinition = """
                CREATE OR ALTER PROCEDURE messaging.Admit
                    @CustomerId bigint, @ClientScope nvarchar(128), @Key nvarchar(128),
                    @RequestHash varbinary(32), @Recipient varchar(20), @Parts nvarchar(max),
                    @Currency char(3), @UnitPriceMinor bigint, @PolicyVersionId bigint,
                    @ExpiresAt datetime2(3)
                AS
                BEGIN
                    SET NOCOUNT ON;
                    SET XACT_ABORT ON;
                    IF @@TRANCOUNT <> 0 THROW 51000, 'Admit owns its transaction', 1;
                    IF @CustomerId IS NULL OR @ClientScope IS NULL OR DATALENGTH(@ClientScope) = 0
                        OR @Key IS NULL OR DATALENGTH(@Key) = 0
                        OR @RequestHash IS NULL OR DATALENGTH(@RequestHash) <> 32
                        THROW 51001, 'Invalid admission identity', 1;

                    BEGIN TRY
                        BEGIN TRANSACTION;
                        DECLARE @submission bigint, @prior binary(32);
                        SELECT @submission = SubmissionId, @prior = RequestHash
                        FROM messaging.IdempotencyClaims WITH (UPDLOCK, HOLDLOCK)
                        WHERE CustomerId = @CustomerId AND ClientScope = @ClientScope AND [Key] = @Key;
                        IF @submission IS NOT NULL
                        BEGIN
                            IF @prior <> @RequestHash THROW 51002, 'Idempotency conflict', 1;
                            COMMIT;
                            SELECT @submission AS SubmissionId, CAST(1 AS bit) AS IsReplay;
                            RETURN;
                        END;

                        DECLARE @now datetime2(3) = SYSUTCDATETIME();
                        IF @Recipient IS NULL OR LEN(@Recipient) = 0 OR @Currency IS NULL
                            OR @UnitPriceMinor IS NULL OR @UnitPriceMinor <= 0
                            OR @PolicyVersionId IS NULL OR @PolicyVersionId <= 0
                            OR @ExpiresAt IS NULL OR @ExpiresAt <= @now
                            OR @Parts IS NULL OR DATALENGTH(@Parts) > 200000 OR ISJSON(@Parts, ARRAY) <> 1
                            THROW 51003, 'Invalid admission payload', 1;

                        DECLARE @segments TABLE (Ordinal int PRIMARY KEY, Encoding smallint, Payload varbinary(max));
                        INSERT @segments
                        SELECT CONVERT(int, j.[key]) + 1, TRY_CONVERT(smallint, p.Encoding),
                               TRY_CONVERT(varbinary(max), p.Payload, 2)
                        FROM OPENJSON(@Parts) j
                        CROSS APPLY OPENJSON(j.value) WITH (Encoding nvarchar(10), Payload nvarchar(300)) p;
                        DECLARE @count int = (SELECT COUNT(*) FROM @segments);
                        IF @count = 0 OR @count > 255 OR EXISTS (
                            SELECT 1 FROM @segments WHERE Encoding IS NULL OR Payload IS NULL OR DATALENGTH(Payload) NOT BETWEEN 1 AND 140
                        ) THROW 51003, 'Invalid parts', 1;

                        DECLARE @producer nvarchar(128);
                        SELECT @producer = route.ProducerName
                        FROM integration.AdmissionPublisherRoutes route WITH (HOLDLOCK)
                        JOIN integration.StreamPublisherAuthorities authority WITH (HOLDLOCK)
                            ON authority.ProducerName = route.ProducerName
                        JOIN integration.StreamIncarnations stream WITH (HOLDLOCK)
                            ON stream.ProducerName = authority.ProducerName
                        JOIN integration.StreamRelayBudgets budget WITH (HOLDLOCK)
                            ON budget.Incarnation = stream.Incarnation
                        WHERE route.CustomerId = @CustomerId AND budget.Reserved <= budget.Capacity - 2
                          AND NOT EXISTS (
                              SELECT 1 FROM integration.StreamPublisherHandoffs handoff WITH (HOLDLOCK)
                              WHERE handoff.ProducerName = route.ProducerName AND handoff.CompletedAt IS NULL
                          );
                        IF @producer IS NULL THROW 51058, 'No usable admission publication route', 1;

                        DECLARE @total bigint = @UnitPriceMinor * CONVERT(bigint, @count);
                        UPDATE customer.AdmissionCredit SET AvailableMinor = AvailableMinor - @total
                        WHERE CustomerId = @CustomerId AND Currency = @Currency AND AvailableMinor >= @total;
                        IF @@ROWCOUNT <> 1 THROW 51004, 'Insufficient or unavailable credit', 1;

                        INSERT messaging.Submissions(CustomerId, ReceivedAt) VALUES (@CustomerId, @now);
                        SET @submission = SCOPE_IDENTITY();
                        INSERT messaging.Messages(SubmissionId, Recipient) VALUES (@submission, @Recipient);
                        DECLARE @message bigint = SCOPE_IDENTITY();
                        INSERT messaging.Parts(MessageId, Ordinal, Encoding, Payload)
                            SELECT @message, Ordinal, Encoding, Payload FROM @segments;
                        INSERT messaging.AdmissionReservations(SubmissionId, Currency, UnitPriceMinor, TotalMinor, PolicyVersionId)
                            VALUES (@submission, @Currency, @UnitPriceMinor, @total, @PolicyVersionId);
                        INSERT messaging.IdempotencyClaims(CustomerId, ClientScope, [Key], RequestHash, SubmissionId, ExpiresAt)
                            VALUES (@CustomerId, @ClientScope, @Key, @RequestHash, @submission, @ExpiresAt);
                        DECLARE @event uniqueidentifier = NEWID();
                        DECLARE @envelope nvarchar(max) = (SELECT @submission AS submissionId FOR JSON PATH, WITHOUT_ARRAY_WRAPPER);
                        INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt)
                            VALUES (@event, @submission, 'AdmissionRecorded', 1, CONVERT(varbinary(max), @envelope), @now);
                        INSERT integration.StreamRelayAssignments (EventId, ProducerName) VALUES (@event, @producer);
                        COMMIT;
                        SELECT @submission AS SubmissionId, CAST(0 AS bit) AS IsReplay;
                    END TRY
                    BEGIN CATCH
                        IF XACT_STATE() <> 0 ROLLBACK;
                        THROW;
                    END CATCH;
                END;
                """;

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(AtomicAdmission.AdmitDefinition.Replace(
            "CREATE PROCEDURE messaging.Admit", "CREATE OR ALTER PROCEDURE messaging.Admit", StringComparison.Ordinal));
        migrationBuilder.Sql("DROP TABLE integration.AdmissionPublisherRoutes;");
    }
}
