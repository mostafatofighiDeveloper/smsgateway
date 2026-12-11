using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace SmsGateway.Infrastructure.Migrations;

[DbContext(typeof(GatewayDbContext))]
[Migration("20261212002000_ScheduleExpiryAndFailoverGuard")]
public sealed class ScheduleExpiryAndFailoverGuard : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("ALTER TABLE messaging.PartSchedules ADD ExpiresAtUtc datetime2(3) NULL;");
        const string anchor = "IF NOT EXISTS (SELECT 1 FROM messaging.DispatchOwners WITH (UPDLOCK, HOLDLOCK)";
        var guard = ProviderFailover.GuardWithFailover();
        if (!guard.Contains(anchor, StringComparison.Ordinal)) throw new InvalidOperationException("Dispatch guard anchor missing.");
        migrationBuilder.Sql(guard.Replace(anchor, """
            IF EXISTS (SELECT 1 FROM messaging.PartSchedules WHERE PartId = @Part
                AND (NotBeforeUtc > SYSUTCDATETIME() OR ExpiresAtUtc <= SYSUTCDATETIME()))
                THROW 51069, 'The scheduled part is outside its send window', 1;
            """ + "\n" + anchor, StringComparison.Ordinal));
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Schedule expiry evidence and the failover guard must be retained.");
}
