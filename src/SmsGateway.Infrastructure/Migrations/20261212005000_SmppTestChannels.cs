using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261212005000_SmppTestChannels")]
public sealed class SmppTestChannels : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF SCHEMA_ID(N'operations') IS NULL EXEC(N'CREATE SCHEMA operations');

        CREATE TABLE operations.SmppTestChannelVersions (
            ChannelId uniqueidentifier NOT NULL,
            Version int NOT NULL,
            Name nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
            Host varchar(45) COLLATE Latin1_General_100_BIN2 NOT NULL,
            Port int NOT NULL,
            SystemId varchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
            ProtectedPassword nvarchar(2048) NOT NULL,
            Tps int NOT NULL,
            IsEnabled bit NOT NULL,
            IsCurrent bit NOT NULL,
            RecordedAtUtc datetime2(3) NOT NULL CONSTRAINT DF_SmppTestChannelVersions_RecordedAtUtc DEFAULT SYSUTCDATETIME(),
            ChangedBy varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
            CONSTRAINT PK_SmppTestChannelVersions PRIMARY KEY (ChannelId, Version),
            CONSTRAINT CK_SmppTestChannelVersions_Version CHECK (Version > 0),
            CONSTRAINT CK_SmppTestChannelVersions_Port CHECK (Port BETWEEN 1 AND 65535),
            CONSTRAINT CK_SmppTestChannelVersions_Tps CHECK (Tps BETWEEN 1 AND 2000),
            CONSTRAINT CK_SmppTestChannelVersions_Name CHECK (LEN(Name) BETWEEN 1 AND 64),
            CONSTRAINT CK_SmppTestChannelVersions_SystemId CHECK (LEN(SystemId) BETWEEN 1 AND 64),
            CONSTRAINT CK_SmppTestChannelVersions_ProtectedPassword CHECK (LEN(ProtectedPassword) BETWEEN 1 AND 2048),
            CONSTRAINT CK_SmppTestChannelVersions_Actor CHECK (LEN(ChangedBy) BETWEEN 1 AND 128)
        );
        CREATE UNIQUE INDEX UX_SmppTestChannelVersions_CurrentName
            ON operations.SmppTestChannelVersions(Name) WHERE IsCurrent = 1;
        CREATE UNIQUE INDEX UX_SmppTestChannelVersions_CurrentId
            ON operations.SmppTestChannelVersions(ChannelId) WHERE IsCurrent = 1;
        CREATE INDEX IX_SmppTestChannelVersions_History
            ON operations.SmppTestChannelVersions(ChannelId, Version DESC)
            INCLUDE (Name, Host, Port, Tps, IsEnabled, RecordedAtUtc);
        """);

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF EXISTS (SELECT 1 FROM operations.SmppTestChannelVersions)
            THROW 51130, 'SMPP channel credential history must be retained.', 1;
        DROP TABLE operations.SmppTestChannelVersions;
        """);
}
