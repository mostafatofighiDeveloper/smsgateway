using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211210000_StorageConsumerCheckpoints")]
public sealed class StorageConsumerCheckpoints : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        CREATE TABLE integration.StorageConsumerCheckpoints (
            Incarnation uniqueidentifier PRIMARY KEY REFERENCES integration.StreamIncarnations(Incarnation),
            CommittedOffset bigint NOT NULL CHECK (CommittedOffset >= 0),
            RecordedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME()
        );
        """);

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("DROP TABLE integration.StorageConsumerCheckpoints;");
}
