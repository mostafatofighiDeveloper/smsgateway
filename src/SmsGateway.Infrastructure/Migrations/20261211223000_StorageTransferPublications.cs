using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211223000_StorageTransferPublications")]
public sealed class StorageTransferPublications : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        CREATE TABLE integration.StorageTransferPublications (
            DestinationIncarnation uniqueidentifier NOT NULL
                REFERENCES integration.StorageCutoverPublisherGrants(DestinationIncarnation),
            StreamOffset bigint NOT NULL CHECK (StreamOffset BETWEEN 1 AND 9998),
            EventId uniqueidentifier NOT NULL REFERENCES integration.OutboxEvents(EventId),
            PRIMARY KEY (DestinationIncarnation, StreamOffset),
            UNIQUE (DestinationIncarnation, EventId)
        );
        """);

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("DROP TABLE integration.StorageTransferPublications;");
}
