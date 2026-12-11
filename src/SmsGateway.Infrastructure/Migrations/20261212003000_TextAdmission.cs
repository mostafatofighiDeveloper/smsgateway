using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261212003000_TextAdmission")]
public sealed class TextAdmission : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE customer.AuthorizedSenders (
                CustomerId bigint NOT NULL REFERENCES customer.Customers(Id),
                Sender varchar(32) COLLATE Latin1_General_100_BIN2 NOT NULL,
                ValidFrom datetime2(3) NOT NULL, ValidUntil datetime2(3) NULL,
                EvidenceId uniqueidentifier NOT NULL,
                CONSTRAINT PK_AuthorizedSenders PRIMARY KEY(CustomerId,Sender),
                CONSTRAINT CK_AuthorizedSenders_Window CHECK(ValidUntil IS NULL OR ValidUntil>ValidFrom)
            );
            CREATE TABLE customer.RecipientConsents (
                CustomerId bigint NOT NULL REFERENCES customer.Customers(Id),
                Recipient varchar(20) NOT NULL,
                GrantedAt datetime2(3) NOT NULL, RevokedAt datetime2(3) NULL,
                EvidenceId uniqueidentifier NOT NULL,
                CONSTRAINT PK_RecipientConsents PRIMARY KEY(CustomerId,Recipient),
                CONSTRAINT CK_RecipientConsents_Window CHECK(RevokedAt IS NULL OR RevokedAt>=GrantedAt)
            );
            ALTER TABLE messaging.Messages ADD Sender varchar(32) COLLATE Latin1_General_100_BIN2 NULL;
            ALTER TABLE messaging.Parts ADD ConcatReference int NULL, ConcatTotal int NULL, ConcatIndex int NULL;
            """);
        migrationBuilder.Sql("""
            ALTER TABLE messaging.Parts ADD CONSTRAINT CK_Parts_Concat_Metadata CHECK(
                (ConcatReference IS NULL AND ConcatTotal IS NULL AND ConcatIndex IS NULL) OR
                (ConcatReference BETWEEN 0 AND 65535 AND ConcatTotal BETWEEN 2 AND 255
                  AND ConcatIndex BETWEEN 1 AND ConcatTotal));
            """);
        var admit = StorageByteAdmission.AdmitDefinition;
        static string ReplaceRequired(string value, string oldText, string newText)
        {
            if (!value.Contains(oldText, StringComparison.Ordinal)) throw new InvalidOperationException("TX01 definition changed.");
            return value.Replace(oldText, newText, StringComparison.Ordinal);
        }
        admit = ReplaceRequired(admit, "@ExpiresAt datetime2(3)", "@ExpiresAt datetime2(3), @Sender varchar(32) = NULL, @RequireConsent bit = 0");
        admit = ReplaceRequired(admit, "DECLARE @now datetime2(3) = SYSUTCDATETIME();", """
            DECLARE @now datetime2(3) = SYSUTCDATETIME();
            IF @RequireConsent = 1
            BEGIN
                IF @Sender IS NULL OR LEN(@Sender) = 0 OR LEN(@Sender) > 32
                    THROW 51003, 'Sender is required', 1;
                IF NOT EXISTS (SELECT 1 FROM customer.AuthorizedSenders WITH (HOLDLOCK)
                    WHERE CustomerId=@CustomerId AND Sender=@Sender AND ValidFrom<=@now
                      AND (ValidUntil IS NULL OR ValidUntil>@now))
                    THROW 51120, 'Sender is not authorized', 1;
                IF NOT EXISTS (SELECT 1 FROM customer.RecipientConsents WITH (HOLDLOCK)
                    WHERE CustomerId=@CustomerId AND Recipient=@Recipient AND GrantedAt<=@now
                      AND (RevokedAt IS NULL OR RevokedAt>@now))
                    THROW 51121, 'Recipient consent is unavailable', 1;
            END;
            """);
        admit = ReplaceRequired(admit,
            "DECLARE @segments TABLE (Ordinal int PRIMARY KEY, Encoding smallint, Payload varbinary(max));",
            "DECLARE @segments TABLE (Ordinal int PRIMARY KEY, Encoding smallint, Payload varbinary(max), ConcatReference int, ConcatTotal int, ConcatIndex int);");
        admit = ReplaceRequired(admit,
            "TRY_CONVERT(varbinary(max), p.Payload, 2)",
            "TRY_CONVERT(varbinary(max), p.Payload, 2), p.ConcatReference, p.ConcatTotal, p.ConcatIndex");
        admit = ReplaceRequired(admit,
            "WITH (Encoding nvarchar(10), Payload nvarchar(300)) p;",
            "WITH (Encoding nvarchar(10), Payload nvarchar(300), ConcatReference int, ConcatTotal int, ConcatIndex int) p;");
        admit = ReplaceRequired(admit,
            "DATALENGTH(Payload) NOT BETWEEN 1 AND 140",
            "DATALENGTH(Payload) NOT BETWEEN 1 AND 140 OR (ConcatReference IS NULL AND (ConcatTotal IS NOT NULL OR ConcatIndex IS NOT NULL)) OR (ConcatReference IS NOT NULL AND (ConcatReference NOT BETWEEN 0 AND 65535 OR ConcatTotal NOT BETWEEN 2 AND 255 OR ConcatIndex NOT BETWEEN 1 AND ConcatTotal))");
        admit = ReplaceRequired(admit,
            "INSERT messaging.Messages(SubmissionId, Recipient) VALUES (@submission, @Recipient);",
            "INSERT messaging.Messages(SubmissionId, Recipient, Sender) VALUES (@submission, @Recipient, @Sender);");
        admit = ReplaceRequired(admit,
            "INSERT messaging.Parts(MessageId, Ordinal, Encoding, Payload)",
            "INSERT messaging.Parts(MessageId, Ordinal, Encoding, Payload, ConcatReference, ConcatTotal, ConcatIndex)");
        admit = ReplaceRequired(admit,
            "SELECT @message, Ordinal, Encoding, Payload FROM @segments;",
            "SELECT @message, Ordinal, Encoding, Payload, ConcatReference, ConcatTotal, ConcatIndex FROM @segments;");
        migrationBuilder.Sql(admit);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Consent and admission evidence require an explicit audited rollback.");
}
