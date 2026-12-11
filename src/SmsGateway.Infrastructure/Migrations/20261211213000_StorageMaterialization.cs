using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211213000_StorageMaterialization")]
public sealed class StorageMaterialization : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        ALTER TABLE integration.StorageConsumerCheckpoints
            ADD EffectsCommitted bit NOT NULL CONSTRAINT DF_StorageCheckpoint_Effects DEFAULT 0;
        CREATE TABLE integration.MaterializedAdmissions (
            EventId uniqueidentifier PRIMARY KEY REFERENCES integration.OutboxEvents(EventId),
            MaterializedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME()
        );
        """);

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        DROP TABLE integration.MaterializedAdmissions;
        ALTER TABLE integration.StorageConsumerCheckpoints DROP CONSTRAINT DF_StorageCheckpoint_Effects;
        ALTER TABLE integration.StorageConsumerCheckpoints DROP COLUMN EffectsCommitted;
        """);
}
