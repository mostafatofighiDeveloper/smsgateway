namespace SmsGateway.Infrastructure;

public sealed class StreamPublisherHandoffCoordinator(SqlStreamPublisherAuthorityStore authorities,
    RabbitMqPublisherHandoff broker)
{
    public async Task<PublisherHandoffState> TransferAsync(string producerName, long expectedGeneration,
        Guid operationId, CancellationToken cancellationToken)
    {
        var handoff = await authorities.BeginAsync(producerName, expectedGeneration, operationId, cancellationToken);
        if (handoff.State != PublisherHandoffState.Started)
            return handoff.State;

        // A crash or uncertain RabbitMQ response leaves the operation pending for operator reconciliation.
        var node = await broker.FenceAndAuthorizeAsync(handoff.ScopeId, expectedGeneration, handoff.VirtualHost,
            handoff.Stream, cancellationToken);
        await authorities.CompleteAsync(producerName, operationId, node, cancellationToken);
        return PublisherHandoffState.Completed;
    }

    /// <summary>Operator recovery. Verifies a prior broker change without changing accounts or permissions.</summary>
    public async Task<PublisherHandoffState> ReconcileAsync(string producerName, long expectedGeneration,
        Guid operationId, CancellationToken cancellationToken)
    {
        var handoff = await authorities.ReadAsync(producerName, expectedGeneration, operationId, cancellationToken);
        if (handoff.State == PublisherHandoffState.Completed)
            return handoff.State;

        var node = await broker.VerifyCompletedTransferAsync(handoff.ScopeId, expectedGeneration, handoff.VirtualHost,
            handoff.Stream, cancellationToken);
        if (node is null)
            return PublisherHandoffState.Pending;

        await authorities.CompleteAsync(producerName, operationId, node, cancellationToken);
        return PublisherHandoffState.Completed;
    }
}
