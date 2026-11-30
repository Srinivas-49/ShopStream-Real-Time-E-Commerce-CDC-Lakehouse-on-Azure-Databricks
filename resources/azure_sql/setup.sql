CREATE TABLE dbo.campaigns (
    campaign_id   INT IDENTITY(1,1) PRIMARY KEY,
    name          NVARCHAR(100) NOT NULL,
    channel       NVARCHAR(20)  NOT NULL,
    discount_pct  DECIMAL(5,2)  NOT NULL,
    start_date    DATE NOT NULL,
    end_date      DATE NOT NULL,
    modified_at   DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE INDEX ix_campaigns_modified ON dbo.campaigns(modified_at);
GO
CREATE TRIGGER dbo.trg_campaigns_modified ON dbo.campaigns AFTER UPDATE AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.campaigns
    SET modified_at = SYSUTCDATETIME()
    WHERE campaign_id IN (SELECT campaign_id FROM inserted);
END;
GO
INSERT INTO dbo.campaigns (name, channel, discount_pct, start_date, end_date)
SELECT TOP (60)
       'campaign ' + CAST(n AS VARCHAR(5)),
       CHOOSE(n % 3 + 1, 'email', 'social', 'search'),
       5 + n % 40,
       DATEADD(DAY, -(n % 60), CAST(SYSUTCDATETIME() AS DATE)),
       DATEADD(DAY,   n % 60,  CAST(SYSUTCDATETIME() AS DATE))
FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) AS t;
GO

CREATE TABLE dbo.stores (
    store_id     INT IDENTITY(1,1) PRIMARY KEY,
    store_code   NVARCHAR(10)  NOT NULL UNIQUE,
    city         NVARCHAR(50)  NOT NULL,
    country      CHAR(2)       NOT NULL,
    manager      NVARCHAR(100) NULL,
    is_open      BIT           NOT NULL DEFAULT 1,
    rv           ROWVERSION
);
CREATE INDEX ix_stores_rv ON dbo.stores(rv);
GO
INSERT INTO dbo.stores (store_code, city, country, manager)
SELECT TOP (40)
       'ST' + RIGHT('000' + CAST(n AS VARCHAR(3)), 3),
       CHOOSE(n % 4 + 1, 'Seattle', 'Hyderabad', 'London', 'Berlin'),
       CHOOSE(n % 4 + 1, 'US',      'IN',        'GB',     'DE'),
       'Manager ' + CAST(n AS VARCHAR(3))
FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) AS t;
GO

CREATE TABLE dbo.inventory_movements (
    movement_id  BIGINT IDENTITY(1,1) PRIMARY KEY,
    store_id     INT          NOT NULL,
    product_id   INT          NOT NULL,
    qty_change   INT          NOT NULL,
    reason       NVARCHAR(20) NOT NULL,
    moved_at     DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
INSERT INTO dbo.inventory_movements (store_id, product_id, qty_change, reason, moved_at)
SELECT TOP (200000)
       1 + ABS(CHECKSUM(NEWID())) % 40,
       1 + ABS(CHECKSUM(NEWID())) % 500,
       CASE WHEN n % 4 IN (0, 3) THEN 1 + n % 20 ELSE -(1 + n % 5) END,
       CHOOSE(n % 4 + 1, 'RECEIPT', 'SALE', 'DAMAGE', 'RETURN'),
       DATEADD(MINUTE, -ABS(CHECKSUM(NEWID())) % 43200, SYSUTCDATETIME())
FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
      FROM sys.all_objects a CROSS JOIN sys.all_objects b) AS t;
GO

ALTER DATABASE CURRENT SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, AUTO_CLEANUP = ON);
GO
CREATE TABLE dbo.suppliers (
    supplier_id    INT PRIMARY KEY,
    name           NVARCHAR(100) NOT NULL,
    country        CHAR(2)       NOT NULL,
    rating         DECIMAL(3,1)  NULL,
    contact_email  NVARCHAR(200) NULL
);
ALTER TABLE dbo.suppliers ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);
GO
INSERT INTO dbo.suppliers (supplier_id, name, country, rating, contact_email)
SELECT TOP (100)
       n,
       'Supplier ' + CAST(n AS VARCHAR(5)),
       CHOOSE(n % 4 + 1, 'US', 'IN', 'GB', 'DE'),
       (n % 50) / 10.0,
       'sales' + CAST(n AS VARCHAR(5)) + '@supplier.example'
FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) AS t;
GO

CREATE SCHEMA etl;
GO
CREATE PROCEDURE etl.usp_simulate_changes AS
BEGIN
    SET NOCOUNT ON;

    UPDATE TOP (3) dbo.campaigns SET discount_pct = discount_pct + 1;

    INSERT INTO dbo.campaigns (name, channel, discount_pct, start_date, end_date)
    VALUES ('flash sale', 'social', 30, '2026-12-01', '2026-12-05');

    INSERT INTO dbo.campaigns (name, channel, discount_pct, start_date, end_date)
    VALUES ('broken campaign', 'fax', 150, '2026-12-10', '2026-12-01');

    UPDATE TOP (2) dbo.stores SET manager = 'New manager';

    INSERT INTO dbo.inventory_movements (store_id, product_id, qty_change, reason)
    SELECT TOP (1000) 1 + n % 40, 1 + n % 500, -1, 'SALE'
    FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.all_objects) AS t;

    INSERT INTO dbo.suppliers (supplier_id, name, country, rating, contact_email)
    SELECT MAX(supplier_id) + 1, 'New supplier', 'IN', 4.2, 'sales@supplier.example'
    FROM dbo.suppliers;

    UPDATE dbo.suppliers SET rating = 3.5
    WHERE supplier_id = (SELECT MAX(supplier_id) - 1 FROM dbo.suppliers);

    DELETE FROM dbo.suppliers
    WHERE supplier_id = (SELECT MIN(supplier_id) FROM dbo.suppliers);
END;
GO
EXEC etl.usp_simulate_changes;
GO

CREATE TABLE etl.watermark (
    table_name      SYSNAME PRIMARY KEY,
    watermark_value DATETIME2(3) NOT NULL,
    updated_at      DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);
INSERT INTO etl.watermark (table_name, watermark_value) VALUES ('dbo.campaigns', '1900-01-01');
GO
CREATE PROCEDURE etl.usp_update_watermark @table_name SYSNAME, @new_value DATETIME2(3) AS
BEGIN
    SET NOCOUNT ON;
    UPDATE etl.watermark SET watermark_value = @new_value, updated_at = SYSUTCDATETIME()
    WHERE table_name = @table_name;
END;
GO

CREATE USER databricks_etl WITH PASSWORD = '<choose-a-strong-password>';
ALTER ROLE db_datareader ADD MEMBER databricks_etl;
GRANT VIEW CHANGE TRACKING ON dbo.suppliers TO databricks_etl;
GRANT VIEW DATABASE STATE TO databricks_etl;
GRANT CREATE TABLE TO databricks_etl;
GRANT INSERT, UPDATE, DELETE, ALTER ON SCHEMA::dbo TO databricks_etl;

SELECT 'campaigns' AS t, COUNT(*) AS n FROM dbo.campaigns UNION ALL
SELECT 'stores', COUNT(*) FROM dbo.stores UNION ALL
SELECT 'inventory_movements', COUNT(*) FROM dbo.inventory_movements UNION ALL
SELECT 'suppliers', COUNT(*) FROM dbo.suppliers;
SELECT CHANGE_TRACKING_CURRENT_VERSION() AS ct_version,
       CAST(MIN_ACTIVE_ROWVERSION() AS BIGINT) AS min_active_rowversion;
