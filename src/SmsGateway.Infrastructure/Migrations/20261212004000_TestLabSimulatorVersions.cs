using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261212004000_TestLabSimulatorVersions")]
public sealed class TestLabSimulatorVersions : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF SCHEMA_ID(N'operations') IS NULL EXEC(N'CREATE SCHEMA operations');

        CREATE TABLE operations.TestLabSimulatorVersions (
            SimulatorId uniqueidentifier NOT NULL,
            Version int NOT NULL,
            Name nvarchar(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
            Protocol varchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL,
            Endpoint varchar(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
            Tps int NOT NULL,
            MaxPending int NOT NULL,
            ResponseDelayMs int NOT NULL,
            SubmitFailurePercent tinyint NOT NULL,
            DeliverySuccessPercent tinyint NOT NULL,
            MinDeliveryDelayMs int NOT NULL,
            MaxDeliveryDelayMs int NOT NULL,
            DesiredState varchar(16) COLLATE Latin1_General_100_BIN2 NOT NULL,
            IsCurrent bit NOT NULL,
            RecordedAtUtc datetime2(3) NOT NULL CONSTRAINT DF_TestLabSimulatorVersions_RecordedAtUtc DEFAULT SYSUTCDATETIME(),
            ChangedBy varchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
            CONSTRAINT PK_TestLabSimulatorVersions PRIMARY KEY (SimulatorId, Version),
            CONSTRAINT CK_TestLabSimulatorVersions_Version CHECK (Version > 0),
            CONSTRAINT CK_TestLabSimulatorVersions_Protocol CHECK (Protocol = 'HTTP'),
            CONSTRAINT CK_TestLabSimulatorVersions_Endpoint CHECK (Endpoint LIKE 'http://127.0.0.1:%' OR Endpoint LIKE 'http://[[]::1[]]:%'),
            CONSTRAINT CK_TestLabSimulatorVersions_Tps CHECK (Tps BETWEEN 1 AND 1000),
            CONSTRAINT CK_TestLabSimulatorVersions_Capacity CHECK (MaxPending BETWEEN 1 AND 4096),
            CONSTRAINT CK_TestLabSimulatorVersions_Delay CHECK (ResponseDelayMs BETWEEN 0 AND 10000 AND MinDeliveryDelayMs BETWEEN 0 AND 60000 AND MaxDeliveryDelayMs BETWEEN MinDeliveryDelayMs AND 60000),
            CONSTRAINT CK_TestLabSimulatorVersions_Percent CHECK (SubmitFailurePercent BETWEEN 0 AND 100 AND DeliverySuccessPercent BETWEEN 0 AND 100),
            CONSTRAINT CK_TestLabSimulatorVersions_State CHECK (DesiredState IN ('Stopped','Running','Draining','Disabled')),
            CONSTRAINT CK_TestLabSimulatorVersions_Actor CHECK (LEN(ChangedBy) BETWEEN 1 AND 128)
        );
        CREATE UNIQUE INDEX UX_TestLabSimulatorVersions_CurrentId
            ON operations.TestLabSimulatorVersions(SimulatorId) WHERE IsCurrent = 1;
        CREATE UNIQUE INDEX UX_TestLabSimulatorVersions_CurrentName
            ON operations.TestLabSimulatorVersions(Name) WHERE IsCurrent = 1;
        CREATE UNIQUE INDEX UX_TestLabSimulatorVersions_CurrentEndpoint
            ON operations.TestLabSimulatorVersions(Endpoint) WHERE IsCurrent = 1;
        CREATE INDEX IX_TestLabSimulatorVersions_History
            ON operations.TestLabSimulatorVersions(SimulatorId, Version DESC) INCLUDE (Name, DesiredState, RecordedAtUtc);
        """);

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.Sql("""
        IF EXISTS (SELECT 1 FROM operations.TestLabSimulatorVersions)
            THROW 51120, 'Simulator configuration history must be retained.', 1;
        DROP TABLE operations.TestLabSimulatorVersions;
        """);
}
