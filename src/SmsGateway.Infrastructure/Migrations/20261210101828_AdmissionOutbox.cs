using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class AdmissionOutbox : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.EnsureSchema(
                name: "messaging");

            migrationBuilder.EnsureSchema(
                name: "integration");

            migrationBuilder.CreateTable(
                name: "Submissions",
                schema: "messaging",
                columns: table => new
                {
                    Id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("SqlServer:Identity", "1, 1"),
                    CustomerId = table.Column<long>(type: "bigint", nullable: false),
                    ReceivedAt = table.Column<DateTime>(type: "datetime2(3)", precision: 3, nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_Submissions", x => x.Id);
                    table.UniqueConstraint("AK_Submissions_CustomerId_Id", x => new { x.CustomerId, x.Id });
                    table.ForeignKey(
                        name: "FK_Submissions_Customers_CustomerId",
                        column: x => x.CustomerId,
                        principalSchema: "customer",
                        principalTable: "Customers",
                        principalColumn: "Id");
                });

            migrationBuilder.CreateTable(
                name: "IdempotencyClaims",
                schema: "messaging",
                columns: table => new
                {
                    CustomerId = table.Column<long>(type: "bigint", nullable: false),
                    ClientScope = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false, collation: "Latin1_General_100_BIN2"),
                    Key = table.Column<string>(type: "nvarchar(128)", maxLength: 128, nullable: false, collation: "Latin1_General_100_BIN2"),
                    RequestHash = table.Column<byte[]>(type: "binary(32)", nullable: false),
                    SubmissionId = table.Column<long>(type: "bigint", nullable: false),
                    ExpiresAt = table.Column<DateTime>(type: "datetime2(3)", precision: 3, nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_IdempotencyClaims", x => new { x.CustomerId, x.ClientScope, x.Key });
                    table.ForeignKey(
                        name: "FK_IdempotencyClaims_Submissions_CustomerId_SubmissionId",
                        columns: x => new { x.CustomerId, x.SubmissionId },
                        principalSchema: "messaging",
                        principalTable: "Submissions",
                        principalColumns: new[] { "CustomerId", "Id" });
                });

            migrationBuilder.CreateTable(
                name: "Messages",
                schema: "messaging",
                columns: table => new
                {
                    Id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("SqlServer:Identity", "1, 1"),
                    SubmissionId = table.Column<long>(type: "bigint", nullable: false),
                    Recipient = table.Column<string>(type: "varchar(20)", unicode: false, maxLength: 20, nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_Messages", x => x.Id);
                    table.ForeignKey(
                        name: "FK_Messages_Submissions_SubmissionId",
                        column: x => x.SubmissionId,
                        principalSchema: "messaging",
                        principalTable: "Submissions",
                        principalColumn: "Id");
                });

            migrationBuilder.CreateTable(
                name: "OutboxEvents",
                schema: "integration",
                columns: table => new
                {
                    EventId = table.Column<Guid>(type: "uniqueidentifier", nullable: false),
                    SubmissionId = table.Column<long>(type: "bigint", nullable: false),
                    EventType = table.Column<string>(type: "varchar(64)", unicode: false, maxLength: 64, nullable: false),
                    SchemaVersion = table.Column<int>(type: "int", nullable: false),
                    Payload = table.Column<byte[]>(type: "varbinary(max)", nullable: false),
                    CreatedAt = table.Column<DateTime>(type: "datetime2(3)", precision: 3, nullable: false),
                    PublishedAt = table.Column<DateTime>(type: "datetime2(3)", precision: 3, nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_OutboxEvents", x => x.EventId);
                    table.ForeignKey(
                        name: "FK_OutboxEvents_Submissions_SubmissionId",
                        column: x => x.SubmissionId,
                        principalSchema: "messaging",
                        principalTable: "Submissions",
                        principalColumn: "Id");
                });

            migrationBuilder.CreateTable(
                name: "Parts",
                schema: "messaging",
                columns: table => new
                {
                    Id = table.Column<long>(type: "bigint", nullable: false)
                        .Annotation("SqlServer:Identity", "1, 1"),
                    MessageId = table.Column<long>(type: "bigint", nullable: false),
                    Ordinal = table.Column<int>(type: "int", nullable: false),
                    Encoding = table.Column<short>(type: "smallint", nullable: false),
                    Payload = table.Column<byte[]>(type: "varbinary(140)", maxLength: 140, nullable: false)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_Parts", x => x.Id);
                    table.CheckConstraint("CK_Parts_Ordinal", "[Ordinal] > 0");
                    table.ForeignKey(
                        name: "FK_Parts_Messages_MessageId",
                        column: x => x.MessageId,
                        principalSchema: "messaging",
                        principalTable: "Messages",
                        principalColumn: "Id");
                });

            migrationBuilder.CreateIndex(
                name: "IX_IdempotencyClaims_CustomerId_SubmissionId",
                schema: "messaging",
                table: "IdempotencyClaims",
                columns: new[] { "CustomerId", "SubmissionId" });

            migrationBuilder.CreateIndex(
                name: "IX_Messages_SubmissionId",
                schema: "messaging",
                table: "Messages",
                column: "SubmissionId");

            migrationBuilder.CreateIndex(
                name: "IX_OutboxEvents_CreatedAt_EventId",
                schema: "integration",
                table: "OutboxEvents",
                columns: new[] { "CreatedAt", "EventId" },
                filter: "[PublishedAt] IS NULL");

            migrationBuilder.CreateIndex(
                name: "IX_OutboxEvents_SubmissionId",
                schema: "integration",
                table: "OutboxEvents",
                column: "SubmissionId");

            migrationBuilder.CreateIndex(
                name: "IX_Parts_MessageId_Ordinal",
                schema: "messaging",
                table: "Parts",
                columns: new[] { "MessageId", "Ordinal" },
                unique: true);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropTable(
                name: "IdempotencyClaims",
                schema: "messaging");

            migrationBuilder.DropTable(
                name: "OutboxEvents",
                schema: "integration");

            migrationBuilder.DropTable(
                name: "Parts",
                schema: "messaging");

            migrationBuilder.DropTable(
                name: "Messages",
                schema: "messaging");

            migrationBuilder.DropTable(
                name: "Submissions",
                schema: "messaging");
        }
    }
}
