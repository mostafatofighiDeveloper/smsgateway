using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261211193000_AdmissionRefundScope")]
public sealed class AdmissionRefundScope : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.AdmissionRefundProfiles (
                CustomerId bigint NOT NULL REFERENCES customer.Customers(Id),
                ClientScope nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
                MessageType varchar(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
                TariffId bigint NOT NULL CHECK (TariffId > 0),
                IsSynthetic bit NOT NULL,
                PRIMARY KEY (CustomerId, ClientScope)
            );
            """);
        migrationBuilder.Sql("""
            CREATE TRIGGER messaging.TR_IdempotencyClaims_SnapshotRefundScope
            ON messaging.IdempotencyClaims AFTER INSERT AS
            INSERT customer.RefundPartScopes(PartId, MessageType, TariffId, IsSynthetic)
            SELECT part.Id, profile.MessageType, profile.TariffId, profile.IsSynthetic
            FROM inserted i
            JOIN customer.AdmissionRefundProfiles profile ON profile.CustomerId = i.CustomerId AND profile.ClientScope = i.ClientScope
            JOIN messaging.Messages m ON m.SubmissionId = i.SubmissionId
            JOIN messaging.Parts part ON part.MessageId = m.Id;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        DROP TRIGGER messaging.TR_IdempotencyClaims_SnapshotRefundScope;
        DROP TABLE customer.AdmissionRefundProfiles;
        """);
}
