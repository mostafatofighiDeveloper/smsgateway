namespace SmsGateway.Contracts;

public sealed record RefundRuleInput(long PolicyVersionId, string ProviderAccount, string MessageType, long TariffId,
    string ReasonCode, int RefundBasisPoints, long MaxMinorPerPart, DateTimeOffset ValidFrom, DateTimeOffset ValidUntil,
    bool IsSynthetic, string? ContractEvidence);
