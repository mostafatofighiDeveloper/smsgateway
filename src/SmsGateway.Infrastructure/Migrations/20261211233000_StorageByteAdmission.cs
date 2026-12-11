using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211233000_StorageByteAdmission")]
public sealed class StorageByteAdmission : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE integration.StreamByteBudgets (
                Incarnation uniqueidentifier PRIMARY KEY REFERENCES integration.StorageCutoverPublisherGrants(DestinationIncarnation),
                LimitBytes bigint NOT NULL CHECK (LimitBytes BETWEEN 1 AND 1000000000000),
                MinDiskFreeBytes bigint NOT NULL CHECK (MinDiskFreeBytes BETWEEN 0 AND 1000000000000000),
                SlotBytes int NOT NULL CHECK (SlotBytes BETWEEN 4096 AND 1048576),
                MaxAgeSeconds int NOT NULL CHECK (MaxAgeSeconds BETWEEN 2 AND 300),
                ReservedBytes bigint NOT NULL DEFAULT 0 CHECK (ReservedBytes >= 0),
                ObservedBytes bigint NOT NULL DEFAULT 0 CHECK (ObservedBytes >= 0),
                ObservedFreeBytes bigint NOT NULL DEFAULT 0 CHECK (ObservedFreeBytes >= 0),
                SampleGeneration bigint NULL,
                ObservedAt datetime2(3) NULL
            );
            """);
        migrationBuilder.Sql("""
            CREATE FUNCTION integration.StreamByteHeadroom (@incarnation uniqueidentifier, @generation bigint)
            RETURNS TABLE AS RETURN
            SELECT SlotBytes, CASE WHEN ObservedAt IS NOT NULL AND SampleGeneration = @generation
                AND DATEADD(second, MaxAgeSeconds, ObservedAt) > SYSUTCDATETIME()
                THEN GREATEST(CONVERT(bigint, 0), LEAST(LimitBytes - ReservedBytes,
                    ObservedFreeBytes - MinDiskFreeBytes - (ReservedBytes - ObservedBytes)))
                ELSE CONVERT(bigint, 0) END AS AvailableBytes
            FROM integration.StreamByteBudgets WITH (HOLDLOCK)
            WHERE Incarnation = @incarnation;
            """);
        migrationBuilder.Sql(AdmitDefinition);
    }

    internal static string AdmitDefinition
    {
        get
        {
            var admit = StoragePhysicalBudget.AdmitDefinition;
            const string join = "ON cutover.DestinationIncarnation = stream.Incarnation";
            const string replay = "@replayAllowance = budget.ReplayAllowance";
            const string guard = "IF @freeAttempts - @replayAllowance <= @pending";
            if (!admit.Contains(join) || !admit.Contains(replay) || !admit.Contains(guard))
                throw new InvalidOperationException("The TX01 admission procedure no longer matches the TX14 byte budget migration.");
            return admit
            .Replace("DECLARE @freeAttempts bigint, @replayAllowance bigint;",
                "DECLARE @freeAttempts bigint, @replayAllowance bigint, @byteAttempts bigint, @slotBytes int;", StringComparison.Ordinal)
            .Replace(join, join + """

                    OUTER APPLY integration.StreamByteHeadroom(stream.Incarnation, authority.Generation) bytes
                    """, StringComparison.Ordinal)
            .Replace(replay, replay + ", @slotBytes = bytes.SlotBytes, @byteAttempts = bytes.AvailableBytes / (4 * bytes.SlotBytes)",
                StringComparison.Ordinal)
            .Replace(guard, """
                IF @slotBytes IS NOT NULL AND (2048 + 512 * @count > @slotBytes OR @byteAttempts - @replayAllowance <= @pending)
                    THROW 51058, 'TX14 byte capacity is unavailable or reserved for drain and replay', 1;
                """ + "\n" + guard, StringComparison.Ordinal);
        }
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(StoragePhysicalBudget.AdmitDefinition);
        migrationBuilder.Sql("""
            DROP FUNCTION integration.StreamByteHeadroom;
            DROP TABLE integration.StreamByteBudgets;
            """);
    }
}
