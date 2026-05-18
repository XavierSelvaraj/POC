--IF DB_ID(N'OrderDb') IS NULL
--    CREATE DATABASE OrderDb;
--GO

USE OrderDb;
GO

IF OBJECT_ID(N'dbo.Orders', N'U') IS NOT NULL DROP TABLE dbo.Orders;
IF OBJECT_ID(N'dbo.ProcessedEvents', N'U') IS NOT NULL DROP TABLE dbo.ProcessedEvents;
IF OBJECT_ID(N'dbo.OutboxMessages', N'U') IS NOT NULL DROP TABLE dbo.OutboxMessages;
GO

CREATE TABLE dbo.Orders (
    Id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    ProductId UNIQUEIDENTIFIER NOT NULL,
    Quantity INT NOT NULL,
    Status NVARCHAR(32) NOT NULL,
    CreatedAt DATETIMEOFFSET NOT NULL
);

CREATE TABLE dbo.OutboxMessages (
    Id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    EventId UNIQUEIDENTIFIER NOT NULL UNIQUE,
    EventType NVARCHAR(128) NOT NULL,
    Payload NVARCHAR(MAX) NOT NULL,
    OccurredAt DATETIMEOFFSET NOT NULL,
    Status NVARCHAR(16) NOT NULL,
    RetryCount INT NOT NULL CONSTRAINT DF_OutboxMessages_RetryCount DEFAULT (0),
    SentAt DATETIMEOFFSET NULL,
    RowVersion ROWVERSION NOT NULL
);

CREATE INDEX IX_OutboxMessages_Pending ON dbo.OutboxMessages (Status, OccurredAt)
    WHERE Status = N'Pending';

CREATE TABLE dbo.ProcessedEvents (
    EventId UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    EventType NVARCHAR(128) NOT NULL,
    ProcessedAt DATETIMEOFFSET NOT NULL
);
GO
