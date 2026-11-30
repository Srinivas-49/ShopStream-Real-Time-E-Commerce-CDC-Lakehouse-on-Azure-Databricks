IF OBJECT_ID('dbo.product_categories') IS NULL
BEGIN
    CREATE TABLE dbo.product_categories (
        category_id INT PRIMARY KEY, parent_id INT NULL REFERENCES dbo.product_categories(category_id),
        name NVARCHAR(50) NOT NULL);
    INSERT INTO dbo.product_categories VALUES
        (1, NULL, 'All'), (2, 1, 'Electronics'), (3, 2, 'Phones'), (4, 2, 'Laptops'),
        (5, 1, 'Home'), (6, 5, 'Kitchen'), (7, 6, 'Coffee machines'), (8, 1, 'Books');
END;
GO

WITH tree AS (
    SELECT category_id, name, CAST(name AS NVARCHAR(400)) AS path, 0 AS depth
    FROM dbo.product_categories WHERE parent_id IS NULL
    UNION ALL
    SELECT c.category_id, c.name, CAST(t.path + N' > ' + c.name AS NVARCHAR(400)), t.depth + 1
    FROM dbo.product_categories c JOIN tree t ON c.parent_id = t.category_id
)
SELECT category_id, REPLICATE(N'   ', depth) + name AS indented_name, path, depth
FROM tree ORDER BY path
OPTION (MAXRECURSION 100);
GO

WITH below AS (
    SELECT category_id, name FROM dbo.product_categories WHERE name = 'Home'
    UNION ALL
    SELECT c.category_id, c.name FROM dbo.product_categories c JOIN below b ON c.parent_id = b.category_id)
SELECT * FROM below;
GO

SELECT TOP (50) store_id, product_id, moved_at, qty_change,
       SUM(qty_change) OVER (PARTITION BY store_id, product_id ORDER BY moved_at, movement_id
                             ROWS UNBOUNDED PRECEDING)                    AS running_stock,
       LAG(moved_at) OVER (PARTITION BY store_id, product_id ORDER BY moved_at) AS previous_movement,
       DATEDIFF(MINUTE, LAG(moved_at) OVER (PARTITION BY store_id, product_id ORDER BY moved_at), moved_at)
                                                                           AS minutes_since_previous
FROM dbo.inventory_movements
WHERE store_id = 7
ORDER BY product_id, moved_at;
GO

SET STATISTICS IO ON;
SET STATISTICS TIME ON;
GO

SELECT SUM(qty_change) FROM dbo.inventory_movements
WHERE store_id = 7 AND moved_at >= DATEADD(DAY, -7, SYSUTCDATETIME());
GO

CREATE INDEX ix_movements_store_time ON dbo.inventory_movements (store_id, moved_at) INCLUDE (qty_change);
GO
SELECT SUM(qty_change) FROM dbo.inventory_movements
WHERE store_id = 7 AND moved_at >= DATEADD(DAY, -7, SYSUTCDATETIME());
GO

SELECT COUNT(*) FROM dbo.inventory_movements WHERE store_id = 7 AND YEAR(moved_at) = 2026;
SELECT COUNT(*) FROM dbo.inventory_movements
WHERE store_id = 7 AND moved_at >= '2026-01-01' AND moved_at < '2027-01-01';
GO

CREATE INDEX ix_movements_damage ON dbo.inventory_movements (moved_at) INCLUDE (store_id, product_id, qty_change)
WHERE reason = 'DAMAGE';
GO

CREATE NONCLUSTERED COLUMNSTORE INDEX ncci_movements
ON dbo.inventory_movements (store_id, product_id, qty_change, reason, moved_at);
GO
SELECT reason, store_id, SUM(qty_change) AS net FROM dbo.inventory_movements GROUP BY reason, store_id;
GO

UPDATE STATISTICS dbo.inventory_movements WITH FULLSCAN;
GO

SELECT TOP (10) d.statement AS table_name, d.equality_columns, d.inequality_columns, d.included_columns,
       s.user_seeks, s.avg_user_impact
FROM sys.dm_db_missing_index_details d
JOIN sys.dm_db_missing_index_groups g ON g.index_handle = d.index_handle
JOIN sys.dm_db_missing_index_group_stats s ON s.group_handle = g.index_group_handle
ORDER BY s.user_seeks * s.avg_user_impact DESC;
GO

SELECT OBJECT_NAME(i.object_id) AS table_name, i.name AS index_name,
       ISNULL(u.user_seeks + u.user_scans + u.user_lookups, 0) AS reads, ISNULL(u.user_updates, 0) AS writes
FROM sys.indexes i
LEFT JOIN sys.dm_db_index_usage_stats u ON u.object_id = i.object_id AND u.index_id = i.index_id AND u.database_id = DB_ID()
WHERE OBJECTPROPERTY(i.object_id, 'IsUserTable') = 1 AND i.type_desc <> 'HEAP'
ORDER BY reads ASC;
GO

SELECT TOP (10) q.query_id, LEFT(t.query_sql_text, 120) AS query_text,
       rs.avg_duration / 1000.0 AS avg_ms, rs.count_executions
FROM sys.query_store_query q
JOIN sys.query_store_query_text t ON t.query_text_id = q.query_text_id
JOIN sys.query_store_plan p ON p.query_id = q.query_id
JOIN sys.query_store_runtime_stats rs ON rs.plan_id = p.plan_id
ORDER BY rs.avg_duration DESC;
GO

SET STATISTICS IO OFF;
SET STATISTICS TIME OFF;
GO
