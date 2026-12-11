using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class DurableInboundReceipt : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.CreateTable(
                name: "InboundReceipts",
                schema: "integration",
                columns: table => new
                {
                    ReceiptId = table.Column<Guid>(type: "uniqueidentifier", nullable: false),
                    ProviderAccount = table.Column<string>(type: "varchar(128)", unicode: false, maxLength: 128, nullable: false),
                    PayloadHash = table.Column<byte[]>(type: "binary(32)", nullable: false),
                    RawPayload = table.Column<byte[]>(type: "varbinary(max)", maxLength: 8192, nullable: false),
                    ReceivedAt = table.Column<DateTime>(type: "datetime2(3)", precision: 3, nullable: false),
                    StoredAt = table.Column<DateTime>(type: "datetime2(3)", precision: 3, nullable: false),
                    ProcessingState = table.Column<string>(type: "varchar(32)", unicode: false, maxLength: 32, nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_InboundReceipts", x => x.ReceiptId);
                });

            migrationBuilder.CreateIndex(
                name: "IX_InboundReceipts_ProviderAccount_StoredAt",
                schema: "integration",
                table: "InboundReceipts",
                columns: new[] { "ProviderAccount", "StoredAt" });
            migrationBuilder.Sql("""
                ALTER TABLE integration.InboundReceipts ADD
                    CONSTRAINT CK_InboundReceipts_PayloadSize CHECK (DATALENGTH(RawPayload) BETWEEN 1 AND 8192),
                    CONSTRAINT CK_InboundReceipts_State CHECK (ProcessingState IN ('PendingCorrelation', 'Quarantined', 'Linked'));
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "InboundReceipts",
                schema: "integration");
        }
    }
}
