namespace SmsGateway.Contracts;

public sealed record SubmissionReport(long SubmissionId, long TotalParts, long DeliveredParts, long FailedParts,
    long PendingDeliveryParts, bool PublicationPending);
