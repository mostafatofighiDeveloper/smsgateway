using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211220000_StorageCutoverPublisherGrants")]
public sealed class StorageCutoverPublisherGrants : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        CREATE TABLE integration.StorageCutoverPublisherGrants (
            DestinationIncarnation uniqueidentifier PRIMARY KEY REFERENCES integration.StreamIncarnations(Incarnation),
            CustomerId bigint NOT NULL REFERENCES customer.Customers(Id),
            DestinationGeneration bigint NOT NULL CHECK (DestinationGeneration > 0),
            ConfirmedOffset bigint NOT NULL CHECK (ConfirmedOffset BETWEEN 1 AND 9998),
            BrokerNode nvarchar(255) NOT NULL,
            CommittedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
            PublishingEnabledAt datetime2(3) NULL
        );
        CREATE UNIQUE INDEX UX_StorageCutoverPublisherGrants_PendingCustomer
            ON integration.StorageCutoverPublisherGrants(CustomerId) WHERE PublishingEnabledAt IS NULL;
        """);

    protected override void Down(MigrationBuilder migrationBuilder) =>
        migrationBuilder.Sql("DROP TABLE integration.StorageCutoverPublisherGrants;");
}
