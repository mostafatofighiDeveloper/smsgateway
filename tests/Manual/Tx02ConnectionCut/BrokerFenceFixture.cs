using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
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

    public async Task TransferAsync(Task originalDisconnected)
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
        await handoff.FenceAndAuthorizeAsync(scope, 1, VirtualHost, stream, default);
        await originalDisconnected.WaitAsync(timeout);
        await RequireConnectionRejectedAsync(OriginalConfig, revoked: true);
        Console.WriteLine("ORIGINAL_BROKER_DISCONNECTED_AND_RECONNECT_REJECTED");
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
