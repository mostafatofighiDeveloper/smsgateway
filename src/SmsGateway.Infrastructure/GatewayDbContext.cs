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
        model.Entity<Submission>(entity =>
        {
            entity.ToTable("Submissions", "messaging");
            entity.HasAlternateKey(row => new { row.CustomerId, row.Id });
            entity.HasOne<Customer>().WithMany().HasForeignKey(row => row.CustomerId).OnDelete(DeleteBehavior.NoAction);
            entity.Property(row => row.ReceivedAt).HasPrecision(3);
        });
        model.Entity<Message>(entity =>
        {
            entity.ToTable("Messages", "messaging");
            entity.Property(row => row.Recipient).HasMaxLength(20).IsUnicode(false);
            entity.HasOne<Submission>().WithMany().HasForeignKey(row => row.SubmissionId).OnDelete(DeleteBehavior.NoAction);
        });
        model.Entity<Part>(entity =>
        {
            entity.ToTable("Parts", "messaging", table => table.HasCheckConstraint("CK_Parts_Ordinal", "[Ordinal] > 0"));
            entity.HasIndex(row => new { row.MessageId, row.Ordinal }).IsUnique();
            entity.Property(row => row.Payload).HasMaxLength(140);
            entity.HasOne<Message>().WithMany().HasForeignKey(row => row.MessageId).OnDelete(DeleteBehavior.NoAction);
        });
        model.Entity<IdempotencyClaim>(entity =>
        {
            entity.ToTable("IdempotencyClaims", "messaging");
            entity.HasKey(row => new { row.CustomerId, row.ClientScope, row.Key });
            entity.Property(row => row.ClientScope).HasMaxLength(128).UseCollation("Latin1_General_100_BIN2");
            entity.Property(row => row.Key).HasMaxLength(128).UseCollation("Latin1_General_100_BIN2");
            entity.Property(row => row.RequestHash).HasColumnType("binary(32)");
            entity.Property(row => row.ExpiresAt).HasPrecision(3);
            entity.HasOne<Submission>().WithMany()
                .HasForeignKey(row => new { row.CustomerId, row.SubmissionId })
                .HasPrincipalKey(row => new { row.CustomerId, row.Id }).OnDelete(DeleteBehavior.NoAction);
        });
        model.Entity<OutboxEvent>(entity =>
        {
            entity.ToTable("OutboxEvents", "integration");
            entity.HasKey(row => row.EventId);
            entity.Property(row => row.EventId).ValueGeneratedNever();
            entity.Property(row => row.EventType).HasMaxLength(64).IsUnicode(false);
            entity.Property(row => row.CreatedAt).HasPrecision(3);
            entity.Property(row => row.PublishedAt).HasPrecision(3);
            entity.HasIndex(row => new { row.CreatedAt, row.EventId }).HasFilter("[PublishedAt] IS NULL");
            entity.HasOne<Submission>().WithMany().HasForeignKey(row => row.SubmissionId).OnDelete(DeleteBehavior.NoAction);
        });
        model.Entity<InboundReceipt>(entity =>
        {
            entity.ToTable("InboundReceipts", "integration");
            entity.HasKey(row => row.ReceiptId);
            entity.Property(row => row.ReceiptId).ValueGeneratedNever();
            entity.Property(row => row.ProviderAccount).HasMaxLength(128).IsUnicode(false);
            entity.Property(row => row.PayloadHash).HasColumnType("binary(32)");
            entity.Property(row => row.RawPayload).HasMaxLength(8192);
            entity.Property(row => row.ReceivedAt).HasPrecision(3);
            entity.Property(row => row.StoredAt).HasPrecision(3);
            entity.Property(row => row.ProcessingState).HasMaxLength(32).IsUnicode(false);
            entity.HasIndex(row => new { row.ProviderAccount, row.StoredAt });
        });
    }

    private sealed class Submission
    {
        public long Id { get; set; }
        public long CustomerId { get; set; }
        public DateTime ReceivedAt { get; set; }
    }

    private sealed class Message
    {
        public long Id { get; set; }
        public long SubmissionId { get; set; }
        public string Recipient { get; set; } = "";
    }

    private sealed class Part
    {
        public long Id { get; set; }
        public long MessageId { get; set; }
        public int Ordinal { get; set; }
        public short Encoding { get; set; }
        public byte[] Payload { get; set; } = [];
    }

    private sealed class IdempotencyClaim
    {
        public long CustomerId { get; set; }
        public string ClientScope { get; set; } = "";
        public string Key { get; set; } = "";
        public byte[] RequestHash { get; set; } = [];
        public long SubmissionId { get; set; }
        public DateTime ExpiresAt { get; set; }
    }

    private sealed class OutboxEvent
    {
        public Guid EventId { get; set; }
        public long SubmissionId { get; set; }
        public string EventType { get; set; } = "";
        public int SchemaVersion { get; set; }
        public byte[] Payload { get; set; } = [];
        public DateTime CreatedAt { get; set; }
        public DateTime? PublishedAt { get; set; }
    }

    private sealed class InboundReceipt
    {
        public Guid ReceiptId { get; set; }
        public string ProviderAccount { get; set; } = "";
        public byte[] PayloadHash { get; set; } = [];
        public byte[] RawPayload { get; set; } = [];
        public DateTime ReceivedAt { get; set; }
        public DateTime StoredAt { get; set; }
        public string ProcessingState { get; set; } = "PendingCorrelation";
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
