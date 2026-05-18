--IF DB_ID(N'InventoryDb') IS NULL
--    CREATE DATABASE InventoryDb;
--GO

USE InventoryDb;
GO

IF OBJECT_ID(N'dbo.StockReservations', N'U') IS NOT NULL DROP TABLE dbo.StockReservations;
IF OBJECT_ID(N'dbo.ProcessedEvents', N'U') IS NOT NULL DROP TABLE dbo.ProcessedEvents;
IF OBJECT_ID(N'dbo.OutboxMessages', N'U') IS NOT NULL DROP TABLE dbo.OutboxMessages;
IF OBJECT_ID(N'dbo.Products', N'U') IS NOT NULL DROP TABLE dbo.Products;
GO

CREATE TABLE dbo.Products (
    ProductId UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    Sku NVARCHAR(64) NOT NULL,
    AvailableQuantity INT NOT NULL
);

CREATE TABLE dbo.ProcessedEvents (
    EventId UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    EventType NVARCHAR(128) NOT NULL,
    ProcessedAt DATETIMEOFFSET NOT NULL
);

CREATE TABLE dbo.StockReservations (
    OrderId UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
    ProductId UNIQUEIDENTIFIER NOT NULL,
    Quantity INT NOT NULL,
    ReservedAt DATETIMEOFFSET NOT NULL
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
GO

-- Seed products for manual testing
DECLARE @Widget UNIQUEIDENTIFIER = '11111111-1111-1111-1111-111111111101';
DECLARE @Gadget UNIQUEIDENTIFIER = '11111111-1111-1111-1111-111111111102';

MERGE dbo.Products AS target
USING (VALUES
    (@Widget, N'WIDGET-001', 100),
    (@Gadget, N'GADGET-001', 25)
) AS source (ProductId, Sku, AvailableQuantity)
ON target.ProductId = source.ProductId
WHEN MATCHED THEN
    UPDATE SET Sku = source.Sku, AvailableQuantity = source.AvailableQuantity
WHEN NOT MATCHED THEN
    INSERT (ProductId, Sku, AvailableQuantity)
    VALUES (source.ProductId, source.Sku, source.AvailableQuantity);
GO
