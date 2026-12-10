using System.Data;
using System.Security.Cryptography;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

internal static class AdmissionRoutingTest
{
    public static async Task RunAsync()
    {
        var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
            ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
        if (!new SqlConnectionStringBuilder(connectionString).InitialCatalog.Equals("SmsGatewayDB",
            StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("This test requires the development database SmsGatewayDB.");

        var id = Guid.NewGuid();
        var producer = $"tx01-route-{id:N}";
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync();
        await using var setup = new SqlCommand("""
            INSERT customer.Tenants(Code, DisplayName) VALUES (@producer, N'TX01 routing integration fixture');
            DECLARE @tenant bigint = SCOPE_IDENTITY();
            INSERT customer.Customers(TenantId, Code) VALUES (@tenant, @producer);
            DECLARE @customer bigint = SCOPE_IDENTITY();
            INSERT customer.AdmissionCredit VALUES (@customer, 'IRR', 100);
            INSERT integration.StreamProducers VALUES (@producer, @producer, 1);
            INSERT integration.StreamPublisherAuthorities (ProducerName, StreamName, VirtualHost, ScopeId, Generation)
            VALUES (@producer, @producer, '/', @scope, 1);
            SELECT @customer;
            """, db);
        setup.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        setup.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = id;
        var customer = (long)(await setup.ExecuteScalarAsync())!;
        var admission = new SqlAdmission(connectionString);
        var hash = SHA256.HashData("routing-integration-fixture"u8);
        Task<AdmissionResult> AdmitAsync(byte[] digest) =>
            admission.AdmitAsync(customer, "routing-test", "same-key", digest, "+12025550123",
                """[{"Encoding":0,"Payload":"41"}]""", "IRR", 10, 1, default);

        await using var mutation = new SqlCommand { Connection = db };
        mutation.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        mutation.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        mutation.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = Guid.NewGuid();
        try
        {
            await RequireUnavailableAsync();
            mutation.CommandText = """
                INSERT integration.AdmissionPublisherRoutes (CustomerId, ProducerName) VALUES (@customer, @producer);
                INSERT integration.StreamIncarnations (ProducerName, Incarnation) VALUES (@producer, @incarnation);
                INSERT integration.StreamRelayBudgets (Incarnation, Capacity, Reserved) VALUES (@incarnation, 3, 3);
                """;
            await mutation.ExecuteNonQueryAsync();
            await RequireUnavailableAsync();
            Console.WriteLine("MISSING_AND_EXHAUSTED_ROUTE_NO_CREDIT_OR_OUTBOX_EFFECTS");

            // Provision usable capacity for this test-only stream. No RabbitMQ stream or credentials are provisioned.
            mutation.CommandText = "UPDATE integration.StreamRelayBudgets SET Capacity = 5 WHERE Incarnation = @incarnation;";
            await mutation.ExecuteNonQueryAsync();
            var pair = await Task.WhenAll(AdmitAsync(hash), AdmitAsync(hash));
            if (pair.Any(result => result.ErrorCode is not null || result.SubmissionId is null)
                || pair[0].SubmissionId != pair[1].SubmissionId || pair.Count(result => result.IsReplay) != 1)
                throw new InvalidOperationException("Concurrent identical admissions did not converge on one submission.");

            await RemoveRouteAsync();
            var replay = await AdmitAsync(hash);
            var conflict = await AdmitAsync(SHA256.HashData("different-fixture"u8));
            if (!replay.IsReplay || replay.SubmissionId != pair[0].SubmissionId || conflict.ErrorCode != "idempotency_conflict")
                throw new InvalidOperationException("Route removal changed the durable idempotency outcome.");
            await RequireEffectsAsync(db, customer, producer, expected: 1);
            Console.WriteLine("ONE_SUBMISSION_ONE_RESERVATION_ONE_ASSIGNED_OUTBOX_REPLAY_STABLE");
        }
        finally { await RemoveRouteAsync(); }

        async Task RequireUnavailableAsync()
        {
            if ((await AdmitAsync(hash)).ErrorCode != "publication_route_unavailable")
                throw new InvalidOperationException("Admission did not reject the unavailable publication route.");
            await RequireEffectsAsync(db, customer, producer, expected: 0);
        }

        async Task RemoveRouteAsync()
        {
            mutation.CommandText = "DELETE integration.AdmissionPublisherRoutes WHERE CustomerId = @customer;";
            await mutation.ExecuteNonQueryAsync();
        }
    }

    private static async Task RequireEffectsAsync(SqlConnection db, long customer, string producer, int expected)
    {
        await using var command = new SqlCommand("""
            SELECT credit.AvailableMinor,
                (SELECT COUNT(*) FROM messaging.IdempotencyClaims WHERE CustomerId = @customer),
                (SELECT COUNT(*) FROM messaging.Submissions WHERE CustomerId = @customer),
                (SELECT COUNT(*) FROM messaging.AdmissionReservations r
                    JOIN messaging.Submissions s ON s.Id = r.SubmissionId WHERE s.CustomerId = @customer),
                (SELECT COUNT(*) FROM customer.AdmissionHoldPostings h
                    JOIN messaging.Submissions s ON s.Id = h.SubmissionId WHERE s.CustomerId = @customer),
                (SELECT COUNT(*) FROM integration.OutboxEvents o
                    JOIN messaging.Submissions s ON s.Id = o.SubmissionId WHERE s.CustomerId = @customer),
                (SELECT COUNT(*) FROM integration.StreamRelayAssignments a
                    JOIN integration.OutboxEvents o ON o.EventId = a.EventId
                    JOIN messaging.Submissions s ON s.Id = o.SubmissionId
                    WHERE s.CustomerId = @customer AND a.ProducerName = @producer AND o.PublishedAt IS NULL)
            FROM customer.AdmissionCredit credit WHERE credit.CustomerId = @customer;
            """, db);
        command.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync() || row.GetInt64(0) != 100 - 10 * expected)
            throw new InvalidOperationException("Unexpected available credit after admission.");
        for (var index = 1; index < row.FieldCount; index++)
            if (row.GetInt32(index) != expected)
                throw new InvalidOperationException($"Unexpected admission effect count in column {index}.");
    }
}
