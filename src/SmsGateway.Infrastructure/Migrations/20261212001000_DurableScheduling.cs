using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261212001000_DurableScheduling")]
public sealed class DurableScheduling : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE messaging.PartSchedules (
                PartId bigint PRIMARY KEY REFERENCES messaging.Parts(Id),
                NotBeforeUtc datetime2(3) NOT NULL,
                RecordedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME()
            );
            CREATE INDEX IX_PartSchedules_Due ON messaging.PartSchedules(NotBeforeUtc, PartId);
            """);
        const string anchor = "IF NOT EXISTS (SELECT 1 FROM messaging.DispatchOwners WITH (UPDLOCK, HOLDLOCK)";
        migrationBuilder.Sql(CancelUnsentParts.GuardWithCancellation().Replace(anchor, """
            IF EXISTS (SELECT 1 FROM messaging.PartSchedules WHERE PartId = @Part AND NotBeforeUtc > SYSUTCDATETIME())
                THROW 51069, 'The scheduled part is not due', 1;
            """ + "\n" + anchor, StringComparison.Ordinal));
    }

    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(CancelUnsentParts.GuardWithCancellation());
        migrationBuilder.Sql("DROP TABLE messaging.PartSchedules;");
    }
}
