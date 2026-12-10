using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace SmsGateway.Infrastructure.Migrations
{
    /// <inheritdoc />
    public partial class AdmissionLedger : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                CREATE TABLE customer.AdmissionHoldPostings (
                    SubmissionId bigint NOT NULL PRIMARY KEY REFERENCES messaging.AdmissionReservations(SubmissionId),
                    Currency char(3) NOT NULL,
                    AmountMinor bigint NOT NULL CHECK (AmountMinor > 0),
                    RecordedAt datetime2(3) NOT NULL
                );
                INSERT customer.AdmissionHoldPostings
                    SELECT r.SubmissionId, r.Currency, r.TotalMinor, s.ReceivedAt
                    FROM messaging.AdmissionReservations r JOIN messaging.Submissions s ON s.Id = r.SubmissionId;
                """);

            migrationBuilder.Sql("""
                CREATE VIEW customer.AdmissionHoldLedger AS
                SELECT p.SubmissionId, s.CustomerId, p.Currency, p.RecordedAt, line.AccountKind, line.AmountMinor
                FROM customer.AdmissionHoldPostings p JOIN messaging.Submissions s ON s.Id = p.SubmissionId
                CROSS APPLY (VALUES ('Available', -p.AmountMinor), ('Held', p.AmountMinor)) line(AccountKind, AmountMinor);
                """);

            migrationBuilder.Sql("""
                CREATE TRIGGER messaging.TR_AdmissionReservations_PostHold
                ON messaging.AdmissionReservations AFTER INSERT AS
                BEGIN
                    SET NOCOUNT ON;
                    INSERT customer.AdmissionHoldPostings(SubmissionId, Currency, AmountMinor, RecordedAt)
                        SELECT SubmissionId, Currency, TotalMinor, SYSUTCDATETIME() FROM inserted;
                END;
                """);

            migrationBuilder.Sql("""
                CREATE TRIGGER customer.TR_AdmissionHoldPostings_Immutable
                ON customer.AdmissionHoldPostings INSTEAD OF UPDATE, DELETE AS
                    THROW 51020, 'Hold postings are immutable', 1;
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.Sql("""
                DROP TRIGGER messaging.TR_AdmissionReservations_PostHold;
                DROP VIEW customer.AdmissionHoldLedger;
                DROP TABLE customer.AdmissionHoldPostings;
                """);
        }
    }
}
