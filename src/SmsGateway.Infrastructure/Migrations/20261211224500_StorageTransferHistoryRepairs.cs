using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211224500_StorageTransferHistoryRepairs")]
public sealed class StorageTransferHistoryRepairs : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        CREATE TABLE integration.StorageTransferHistoryRepairs (
            DestinationIncarnation uniqueidentifier PRIMARY KEY
                REFERENCES integration.StorageCutoverPublisherGrants(DestinationIncarnation),
            OriginalSourceIncarnation uniqueidentifier NOT NULL REFERENCES integration.StreamIncarnations(Incarnation),
            ReconstructedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
            CHECK (DestinationIncarnation <> OriginalSourceIncarnation)
        );
        """);

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("DROP TABLE integration.StorageTransferHistoryRepairs;");
}
