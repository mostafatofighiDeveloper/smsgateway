using System.Data;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using SmsGateway.Infrastructure;

internal sealed class BrokerFenceFixture : IAsyncDisposable
{
    private const string VirtualHost = "/";
    private const string PermissionPath = "api/permissions/%2F/";
    private readonly HttpClient management;
    private readonly IPEndPoint endpoint;
    private readonly Guid scope;
    private readonly string stream;
    private readonly TimeSpan timeout;
    private bool originalCreated;
    private bool replacementCreated;

    public BrokerFenceFixture(StreamSystemConfig admin, IPEndPoint endpoint, Guid scope, string stream, TimeSpan timeout)
    {
        this.endpoint = endpoint;
        this.scope = scope;
        this.stream = stream;
        this.timeout = timeout;
        management = new HttpClient
        {
            BaseAddress = new Uri("http://127.0.0.1:15672/"),
            Timeout = timeout
        };
        var credentials = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{admin.UserName}:{admin.Password}"));
        management.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", credentials);
        OriginalConfig = NewConfig(admin, 1);
        ReplacementConfig = NewConfig(admin, 2);
    }

    public StreamSystemConfig OriginalConfig { get; }
    public StreamSystemConfig ReplacementConfig { get; }
    public RabbitMqPublisherHandoff BrokerHandoff => new(management);

    public HttpClient CreateManagementClient(HttpMessageHandler handler)
    {
        var client = new HttpClient(handler) { BaseAddress = management.BaseAddress, Timeout = timeout };
        client.DefaultRequestHeaders.Authorization = management.DefaultRequestHeaders.Authorization;
        return client;
    }

    public async Task<string?> ReadOriginalWritePermissionAsync()
    {
        using var response = await management.GetAsync(PermissionPath + OriginalConfig.UserName);
        response.EnsureSuccessStatusCode();
        var permission = await response.Content.ReadFromJsonAsync<System.Text.Json.JsonElement>();
        return permission.GetProperty("write").GetString();
    }

    public async Task ProvisionAsync()
    {
        await CreateAccountAsync(OriginalConfig);
        originalCreated = true;
        await CreateAccountAsync(ReplacementConfig);
        replacementCreated = true;
        var pattern = RabbitMqPublisherHandoff.StreamPattern(stream);
        using var permissions = await management.PutAsJsonAsync(PermissionPath + OriginalConfig.UserName,
            new { configure = "(?!)", write = pattern, read = pattern });
        permissions.EnsureSuccessStatusCode();
    }

    public async Task SealDestinationAsync()
    {
        using var permissions = await management.PutAsJsonAsync(PermissionPath + OriginalConfig.UserName,
            new { configure = "(?!)", write = "(?!)", read = RabbitMqPublisherHandoff.StreamPattern(stream) });
        permissions.EnsureSuccessStatusCode();
    }

    public async Task RegisterAuthorityAsync(SqlConnection control, string producer)
    {
        await using var command = new SqlCommand("""
            INSERT integration.StreamPublisherAuthorities (ProducerName, StreamName, VirtualHost, ScopeId, Generation)
            VALUES (@producer, @stream, @vhost, @scope, 1);
            """, control);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = stream;
        command.Parameters.Add("@vhost", SqlDbType.NVarChar, 128).Value = VirtualHost;
        command.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = scope;
        await command.ExecuteNonQueryAsync();
    }

    public async Task TransferAsync(Task originalDisconnected, string connectionString, string producer, bool reconcile)
    {
        var handoff = new RabbitMqPublisherHandoff(management);
        try
        {
            await handoff.FenceAndAuthorizeAsync(scope, 1, VirtualHost, stream + "-wrong", default);
            throw new InvalidOperationException("An ownership transfer accepted the wrong stream.");
        }
        catch (InvalidOperationException error) when (error.Message == "The original account must be dedicated to this stream.")
        {
            Console.WriteLine("WRONG_STREAM_HANDOFF_REJECTED");
        }

        await RequireConnectionRejectedAsync(ReplacementConfig, revoked: false);
        Console.WriteLine("REPLACEMENT_BROKER_ACCESS_BLOCKED_BEFORE_FENCING");
        var authorities = new SqlStreamPublisherAuthorityStore(connectionString);
        var coordinator = new StreamPublisherHandoffCoordinator(authorities, handoff);
        var operation = Guid.NewGuid();
        if (await authorities.ReadActiveGenerationAsync(producer, default) != 1)
            throw new InvalidOperationException("Expected an active generation before the transfer.");

        if (reconcile)
        {
            if ((await authorities.BeginAsync(producer, 1, operation, default)).State != PublisherHandoffState.Started)
                throw new InvalidOperationException("Expected a newly recorded transfer.");
            await handoff.FenceAndAuthorizeAsync(scope, 1, VirtualHost, stream, default);
            // Simulate process loss after RabbitMQ changed access but before SQL recorded completion.
            if (await authorities.ReadActiveGenerationAsync(producer, default) is not null
                || await coordinator.TransferAsync(producer, 1, operation, default) != PublisherHandoffState.Pending)
                throw new InvalidOperationException("The ambiguous operation advanced without reconciliation.");

            var recovery = new StreamPublisherHandoffCoordinator(new SqlStreamPublisherAuthorityStore(connectionString), handoff);
            if (await recovery.ReconcileAsync(producer, 1, operation, default) != PublisherHandoffState.Completed)
                throw new InvalidOperationException("Verified RabbitMQ state did not recover the handoff.");
            Console.WriteLine("BROKER_TRANSFER_RECONCILED_AFTER_MISSING_SQL_COMPLETION");
        }
        else if (await coordinator.TransferAsync(producer, 1, operation, default) != PublisherHandoffState.Completed)
        {
            throw new InvalidOperationException("The ownership transfer did not complete.");
        }

        await originalDisconnected.WaitAsync(timeout);
        await RequireConnectionRejectedAsync(OriginalConfig, revoked: true);
        Console.WriteLine("ORIGINAL_BROKER_DISCONNECTED_AND_RECONNECT_REJECTED");

        var reopened = new SqlStreamPublisherAuthorityStore(connectionString);
        var restarted = new StreamPublisherHandoffCoordinator(reopened, handoff);
        if (await reopened.ReadActiveGenerationAsync(producer, default) != 2
            || await restarted.TransferAsync(producer, 1, operation, default) != PublisherHandoffState.Completed)
            throw new InvalidOperationException("The verified generation or completed operation was not recovered.");
        await RequireBeginRejectedAsync(reopened, producer, generation: 1, sqlError: 51052);
        Console.WriteLine("GENERATION_2_PERSISTED_COMPLETED_REPLAY_ACCEPTED_STALE_OWNER_REJECTED");
    }

    public async Task AssertInterruptedHandoffStaysPendingAsync(string connectionString, string producer)
    {
        var operation = Guid.NewGuid();
        var original = new SqlStreamPublisherAuthorityStore(connectionString);
        var competing = new SqlStreamPublisherAuthorityStore(connectionString);
        var results = await Task.WhenAll(original.BeginAsync(producer, 1, operation, default),
            competing.BeginAsync(producer, 1, operation, default));
        if (results.Count(result => result.State == PublisherHandoffState.Started) != 1
            || results.Count(result => result.State == PublisherHandoffState.Pending) != 1)
            throw new InvalidOperationException("Two callers did not converge on one durable handoff.");

        // Simulate process loss after SQL commit but before the operator performs the broker action.
        var reopened = new SqlStreamPublisherAuthorityStore(connectionString);
        var restarted = new StreamPublisherHandoffCoordinator(reopened, new RabbitMqPublisherHandoff(management));
        if (await reopened.ReadActiveGenerationAsync(producer, default) is not null
            || await restarted.TransferAsync(producer, 1, operation, default) != PublisherHandoffState.Pending
            || await restarted.ReconcileAsync(producer, 1, operation, default) != PublisherHandoffState.Pending)
            throw new InvalidOperationException("The interrupted ownership transfer did not stay pending.");
        await RequireBeginRejectedAsync(reopened, producer, generation: 1, sqlError: 51053);
        await RequireConnectionRejectedAsync(ReplacementConfig, revoked: false);
        Console.WriteLine("INTERRUPTED_HANDOFF_PENDING_NO_ACTIVE_GENERATION_NO_BROKER_GRANT");
    }

    private static async Task RequireBeginRejectedAsync(SqlStreamPublisherAuthorityStore store, string producer,
        long generation, int sqlError)
    {
        try { await store.BeginAsync(producer, generation, Guid.NewGuid(), default); }
        catch (SqlException error) when (error.Number == sqlError) { return; }
        throw new InvalidOperationException($"Expected SQL rejection {sqlError} for a new handoff.");
    }

    private async Task RequireConnectionRejectedAsync(StreamSystemConfig config, bool revoked)
    {
        Client client;
        try
        {
            client = await Client.Create(new ClientParameters
            {
                Endpoint = endpoint,
                UserName = config.UserName,
                Password = config.Password,
                VirtualHost = VirtualHost,
                RpcTimeOut = timeout
            });
        }
        catch (AuthenticationFailureException) when (revoked) { return; }
        catch (VirtualHostAccessFailureException) when (!revoked) { return; }
        await client.Close("TX02 test observed unexpected access");
        throw new InvalidOperationException("An unauthorized TX02 owner connected to RabbitMQ.");
    }

    private StreamSystemConfig NewConfig(StreamSystemConfig admin, long generation) => admin with
    {
        UserName = RabbitMqPublisherHandoff.OwnerUser(scope, generation),
        Password = Convert.ToHexString(RandomNumberGenerator.GetBytes(32))
    };

    private async Task CreateAccountAsync(StreamSystemConfig config)
    {
        using var response = await management.PutAsJsonAsync($"api/users/{config.UserName}",
            new { password = config.Password, tags = Array.Empty<string>() });
        response.EnsureSuccessStatusCode();
    }

    private async Task RemoveAccountAsync(string user)
    {
        using var response = await management.DeleteAsync($"api/users/{user}");
        if (response.StatusCode != HttpStatusCode.NotFound)
            response.EnsureSuccessStatusCode();
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (originalCreated)
                await RemoveAccountAsync(OriginalConfig.UserName);
        }
        finally
        {
            try
            {
                if (replacementCreated)
                    await RemoveAccountAsync(ReplacementConfig.UserName);
            }
            finally { management.Dispose(); }
        }
    }
}
