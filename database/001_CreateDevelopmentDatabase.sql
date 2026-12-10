-- Development bootstrap only. No schema or destructive operation.
IF DB_ID(N'SmsGatewayDB') IS NULL
BEGIN
    CREATE DATABASE [SmsGatewayDB];
END;
