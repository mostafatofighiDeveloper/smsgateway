using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace SmsGateway.Infrastructure;

public sealed class GatewayDbContext(DbContextOptions<GatewayDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Tenant>(entity =>
        {
            entity.ToTable("Tenants", "customer");
            entity.HasKey(row => row.Id);
            entity.Property(row => row.Code).HasMaxLength(64).IsUnicode(false);
            entity.Property(row => row.DisplayName).HasMaxLength(256);
            entity.HasIndex(row => row.Code).IsUnique();
        });
        model.Entity<Customer>(entity =>
        {
            entity.ToTable("Customers", "customer");
            entity.HasKey(row => row.Id);
            entity.Property(row => row.Code).HasMaxLength(64).IsUnicode(false);
            entity.HasIndex(row => new { row.TenantId, row.Code }).IsUnique();
            entity.HasOne<Tenant>().WithMany().HasForeignKey(row => row.TenantId).OnDelete(DeleteBehavior.NoAction);
        });
    }

    private sealed class Tenant
    {
        public long Id { get; set; }
        public string Code { get; set; } = "";
        public string DisplayName { get; set; } = "";
    }

    private sealed class Customer
    {
        public long Id { get; set; }
        public long TenantId { get; set; }
        public string Code { get; set; } = "";
    }
}

public sealed class GatewayDesignFactory : IDesignTimeDbContextFactory<GatewayDbContext>
{
    public GatewayDbContext CreateDbContext(string[] args)
    {
        var connection = Environment.GetEnvironmentVariable("SMSGATEWAY_MIGRATION_CONNECTION")
            ?? "Server=localhost;Database=SmsGatewayDB;Integrated Security=True;Encrypt=True";
        return new GatewayDbContext(new DbContextOptionsBuilder<GatewayDbContext>().UseSqlServer(connection).Options);
    }
}
