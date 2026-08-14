-- ============================================================
-- mssql-log-sync 演示：持续随机业务数据生成器
-- 用法（Ctrl-C 结束）：
--   docker cp scripts/gen-biz-data.sql mssql-2019:/tmp/ && \
--   docker exec -it mssql-2019 /opt/mssql-tools18/bin/sqlcmd -C -S localhost \
--     -U sa -P 'Test@123456' -d LogSyncTest -i /tmp/gen-biz-data.sql
-- 行为：每轮随机对 20 张表做 INSERT（随机行数 1-10 行），
--       并对订单/库存/商品做状态流转 UPDATE 与少量 DELETE，
--       每轮间隔 @delayMs 毫秒（默认 800），持续到按 Ctrl-C。
-- 参数（sqlcmd -v）：delay=800（轮间隔 ms） rounds=0（0=无限）
-- ============================================================
USE LogSyncTest;
GO

-- 参数（改这里，或用 sqlcmd -v delay=800 rounds=0）：
--   delay  = 轮间隔毫秒（默认 800）
--   rounds = 轮数上限（0 = 无限，默认 0）
DECLARE @delayMs INT = 800;
DECLARE @maxRounds INT = 0;
DECLARE @delayStr NVARCHAR(12) = CONCAT('00:00:00.', RIGHT('000' + CAST(@delayMs AS VARCHAR(10)), 3));
DECLARE @round INT = 0;
DECLARE @i INT, @r INT, @n INT, @rid INT, @oid INT, @pid INT, @cid INT;
DECLARE @cntO INT = 0, @cntC INT = 0, @cntP INT = 0;
DECLARE @ts DATETIME2 = SYSDATETIME();

PRINT N'=== 随机业务数据生成器启动: LogSyncTest / 20 张 biz_* 表 ===';

WHILE (@maxRounds = 0 OR @round < @maxRounds)
BEGIN
    SET @round = @round + 1;
    SET @ts = SYSDATETIME();

    -- 1) 客户（1-4 个新客户，随机 VIP/拉黑）
    SET @n = 1 + ABS(CHECKSUM(NEWID())) % 4;
    SET @i = 0;
    WHILE @i < @n
    BEGIN
        SET @i = @i + 1;
        BEGIN TRY
            INSERT INTO dbo.biz_customers (name, email, phone, level, balance, is_vip, is_blocked)
            VALUES (CONCAT(N'客户', ABS(CHECKSUM(NEWID())) % 900000 + 100000),
                    CONCAT('cust', ABS(CHECKSUM(NEWID())) % 900000 + 100000, '@mail.com'),
                    CONCAT('139', RIGHT('00000000' + CAST(ABS(CHECKSUM(NEWID())) % 100000000 AS VARCHAR(8)), 8)),
                    1 + ABS(CHECKSUM(NEWID())) % 5,
                    CAST(ABS(CHECKSUM(NEWID())) % 100000 AS DECIMAL(10,2)) / 100,
                    CASE WHEN ABS(CHECKSUM(NEWID())) % 10 = 0 THEN 1 ELSE 0 END,
                    CASE WHEN ABS(CHECKSUM(NEWID())) % 50 = 0 THEN 1 ELSE 0 END);
        END TRY BEGIN CATCH END CATCH
    END

    -- 2) 商品（1-3 个新品 + 20% 概率调价/上下架）
    SET @n = 1 + ABS(CHECKSUM(NEWID())) % 3;
    SET @i = 0;
    WHILE @i < @n
    BEGIN
        SET @i = @i + 1;
        BEGIN TRY
            INSERT INTO dbo.biz_products (sku, name, category_id, price, cost, stock_qty, is_active, is_deleted)
            VALUES (CONCAT('SKU', ABS(CHECKSUM(NEWID())) % 9000000 + 1000000),
                    CONCAT(N'商品', ABS(CHECKSUM(NEWID())) % 900000 + 100000),
                    1 + ABS(CHECKSUM(NEWID())) % 6,
                    CAST(ABS(CHECKSUM(NEWID())) % 500000 AS DECIMAL(10,2)) / 100,
                    CAST(ABS(CHECKSUM(NEWID())) % 300000 AS DECIMAL(10,2)) / 100,
                    ABS(CHECKSUM(NEWID())) % 5000,
                    1, 0);
        END TRY BEGIN CATCH END CATCH
    END
    IF ABS(CHECKSUM(NEWID())) % 5 = 0
    BEGIN TRY
        UPDATE TOP (1) dbo.biz_products
        SET price = CAST(ABS(CHECKSUM(NEWID())) % 500000 AS DECIMAL(10,2)) / 100,
            is_active = CASE WHEN ABS(CHECKSUM(NEWID())) % 3 = 0 THEN 0 ELSE 1 END,
            updated_at = SYSDATETIME()
        WHERE is_deleted = 0;
    END TRY BEGIN CATCH END CATCH

    -- 3) 订单 + 明细（1-5 个新订单，每单 1-3 条明细；30% 概率随即支付/发货/完成）
    SET @n = 1 + ABS(CHECKSUM(NEWID())) % 5;
    SET @i = 0;
    WHILE @i < @n
    BEGIN
        SET @i = @i + 1;
        BEGIN TRY
            INSERT INTO dbo.biz_orders (order_no, customer_id, amount, status, is_paid, is_shipped)
            SELECT TOP (1)
                   CONCAT('ORD', FORMAT(@ts, 'yyyyMMddHHmmss'), ABS(CHECKSUM(NEWID())) % 1000),
                   customer_id,
                   CAST(ABS(CHECKSUM(NEWID())) % 500000 AS DECIMAL(12,2)) / 100,
                   0, 0, 0
            FROM dbo.biz_customers
            ORDER BY NEWID();
            SET @oid = SCOPE_IDENTITY();
            SET @r = 1 + ABS(CHECKSUM(NEWID())) % 3;
            SET @rid = 0;
            WHILE @rid < @r
            BEGIN
                SET @rid = @rid + 1;
                INSERT INTO dbo.biz_order_items (order_id, product_id, qty, unit_price, discount)
                SELECT @oid, product_id,
                       1 + ABS(CHECKSUM(NEWID())) % 5,
                       price,
                       CAST(ABS(CHECKSUM(NEWID())) % 200 AS DECIMAL(5,2)) / 100
                FROM dbo.biz_products
                WHERE product_id = (SELECT TOP 1 product_id FROM dbo.biz_products ORDER BY NEWID());
            END
        END TRY BEGIN CATCH END CATCH
    END
    IF ABS(CHECKSUM(NEWID())) % 3 = 0
    BEGIN TRY
        UPDATE TOP (1) dbo.biz_orders SET status = 1, is_paid = 1, created_at = SYSDATETIME() WHERE status = 0;
        INSERT INTO dbo.biz_payments (order_id, pay_no, method, amount)
        SELECT TOP (1) order_id, CONCAT('PAY', ABS(CHECKSUM(NEWID())) % 900000000 + 100000000),
               1 + ABS(CHECKSUM(NEWID())) % 3, amount
        FROM dbo.biz_orders WHERE status = 1 AND order_id NOT IN (SELECT order_id FROM dbo.biz_payments)
        ORDER BY NEWID();
    END TRY BEGIN CATCH END CATCH
    IF ABS(CHECKSUM(NEWID())) % 5 = 0
    BEGIN TRY
        UPDATE TOP (1) dbo.biz_orders SET status = 2, is_shipped = 1 WHERE status = 1;
        INSERT INTO dbo.biz_shipping (order_id, carrier, tracking_no, status, shipped_at)
        SELECT TOP (1) order_id, CASE WHEN ABS(CHECKSUM(NEWID())) % 3 = 0 THEN N'顺丰' WHEN ABS(CHECKSUM(NEWID())) % 2 = 0 THEN N'中通' ELSE N'圆通' END,
               CONCAT('SF', ABS(CHECKSUM(NEWID())) % 9000000000 + 1000000000), 1, SYSDATETIME()
        FROM dbo.biz_orders WHERE status = 2 AND order_id NOT IN (SELECT order_id FROM dbo.biz_shipping)
        ORDER BY NEWID();
    END TRY BEGIN CATCH END CATCH

    -- 4) 库存变动（40% 概率：随机出入库 + 盘点时间刷新）
    IF ABS(CHECKSUM(NEWID())) % 5 < 2
    BEGIN TRY
        UPDATE TOP (2) dbo.biz_inventory
        SET qty = qty + (ABS(CHECKSUM(NEWID())) % 201 - 100),
            reserved_qty = ABS(CHECKSUM(NEWID())) % 50,
            last_checked = SYSDATETIME()
        WHERE inv_id = (SELECT TOP 1 inv_id FROM dbo.biz_inventory ORDER BY NEWID());
    END TRY BEGIN CATCH END CATCH
    IF NOT EXISTS (SELECT 1 FROM dbo.biz_inventory) AND EXISTS (SELECT 1 FROM dbo.biz_products)
    BEGIN TRY
        INSERT INTO dbo.biz_inventory (product_id, warehouse_id, qty, reserved_qty)
        SELECT TOP (3) product_id, 1 + ABS(CHECKSUM(NEWID())) % 3,
               ABS(CHECKSUM(NEWID())) % 1000, 0
        FROM dbo.biz_products ORDER BY NEWID();
    END TRY BEGIN CATCH END CATCH

    -- 5) 评价 / 优惠券 / 券使用 / 营销活动 / 采购单（各 0-2 条）
    SET @n = ABS(CHECKSUM(NEWID())) % 3;
    SET @i = 0;
    WHILE @i < @n
    BEGIN
        SET @i = @i + 1;
        BEGIN TRY
            INSERT INTO dbo.biz_reviews (product_id, customer_id, rating, content, is_verified)
            SELECT (SELECT TOP 1 product_id FROM dbo.biz_products ORDER BY NEWID()),
                   (SELECT TOP 1 customer_id FROM dbo.biz_customers ORDER BY NEWID()),
                   1 + ABS(CHECKSUM(NEWID())) % 5,
                   CONCAT(N'评价内容', ABS(CHECKSUM(NEWID())) % 1000),
                   CASE WHEN ABS(CHECKSUM(NEWID())) % 3 = 0 THEN 1 ELSE 0 END;
            INSERT INTO dbo.biz_coupons (code, type, value, min_amount, expires_at, issued_qty, used_qty)
            VALUES (CONCAT('CP', ABS(CHECKSUM(NEWID())) % 9000000 + 1000000),
                    1 + ABS(CHECKSUM(NEWID())) % 2,
                    CAST(ABS(CHECKSUM(NEWID())) % 10000 AS DECIMAL(10,2)) / 100,
                    CAST(ABS(CHECKSUM(NEWID())) % 10000 AS DECIMAL(10,2)) / 100,
                    DATEADD(day, 1 + ABS(CHECKSUM(NEWID())) % 30, SYSDATETIME()),
                    ABS(CHECKSUM(NEWID())) % 1000, 0);
            INSERT INTO dbo.biz_campaigns (name, start_at, end_at, budget, spent, is_active, is_deleted)
            VALUES (CONCAT(N'活动', ABS(CHECKSUM(NEWID())) % 9000 + 1000),
                    DATEADD(hour, -ABS(CHECKSUM(NEWID())) % 48, SYSDATETIME()),
                    DATEADD(hour, 1 + ABS(CHECKSUM(NEWID())) % 168, SYSDATETIME()),
                    CAST(ABS(CHECKSUM(NEWID())) % 2000000 AS DECIMAL(12,2)) / 100,
                    CAST(ABS(CHECKSUM(NEWID())) % 200000 AS DECIMAL(12,2)) / 100,
                    1, 0);
            INSERT INTO dbo.biz_purchase_orders (supplier_id, warehouse_id, po_no, total, status, ordered_at)
            SELECT TOP (1) s.supplier_id, w.warehouse_id,
                   CONCAT('PO', ABS(CHECKSUM(NEWID())) % 9000000 + 1000000),
                   CAST(ABS(CHECKSUM(NEWID())) % 2000000 AS DECIMAL(12,2)) / 100,
                   ABS(CHECKSUM(NEWID())) % 4, SYSDATETIME()
            FROM dbo.biz_suppliers s CROSS JOIN dbo.biz_warehouses w
            ORDER BY NEWID();
        END TRY BEGIN CATCH END CATCH
    END

    -- 6) 员工/目标/审计（少量，含多 bit 列）
    IF ABS(CHECKSUM(NEWID())) % 4 = 0
    BEGIN TRY
        INSERT INTO dbo.biz_employees (dept_id, name, title, salary, hired_at, is_active, is_manager, is_probation)
        SELECT TOP (1) dept_id,
               CONCAT(N'员工', ABS(CHECKSUM(NEWID())) % 9000 + 1000),
               CASE WHEN ABS(CHECKSUM(NEWID())) % 3 = 0 THEN N'专员' WHEN ABS(CHECKSUM(NEWID())) % 2 = 0 THEN N'主管' ELSE N'经理' END,
               CAST(5000 + ABS(CHECKSUM(NEWID())) % 30000 AS DECIMAL(10,2)),
               DATEADD(day, -ABS(CHECKSUM(NEWID())) % 2000, CAST(SYSDATETIME() AS DATE)),
               1, CASE WHEN ABS(CHECKSUM(NEWID())) % 10 = 0 THEN 1 ELSE 0 END,
               CASE WHEN ABS(CHECKSUM(NEWID())) % 5 = 0 THEN 1 ELSE 0 END
        FROM dbo.biz_departments
        ORDER BY NEWID();
    END TRY BEGIN CATCH END CATCH
    IF ABS(CHECKSUM(NEWID())) % 4 = 0
    BEGIN TRY
        INSERT INTO dbo.biz_sales_targets (year, month, category_id, target_amount, achieved)
        VALUES (YEAR(@ts), MONTH(@ts), 1 + ABS(CHECKSUM(NEWID())) % 6,
                CAST(100000 + ABS(CHECKSUM(NEWID())) % 900000 AS DECIMAL(12,2)),
                CAST(ABS(CHECKSUM(NEWID())) % 900000 AS DECIMAL(12,2)));
    END TRY BEGIN CATCH END CATCH
    IF ABS(CHECKSUM(NEWID())) % 5 = 0
    BEGIN TRY
        INSERT INTO dbo.biz_audit_logs (table_name, op, row_key, old_value, new_value, operator)
        VALUES (N'biz_orders', N'UPDATE', CONCAT('order_id=', ABS(CHECKSUM(NEWID())) % 1000),
                N'status=0', N'status=1', CONCAT(N'admin', ABS(CHECKSUM(NEWID())) % 100));
    END TRY BEGIN CATCH END CATCH

    -- 7) 少量 DELETE（5% 概率删一个取消订单对应的明细或过期日志）
    IF ABS(CHECKSUM(NEWID())) % 20 = 0
    BEGIN TRY
        DELETE TOP (1) FROM dbo.biz_order_items
        WHERE order_id = (SELECT TOP 1 order_id FROM dbo.biz_orders WHERE status = 4 ORDER BY NEWID());
    END TRY BEGIN CATCH END CATCH

    IF @round % 10 = 0
    BEGIN
        SET @cntO = (SELECT COUNT(*) FROM dbo.biz_orders);
        SET @cntC = (SELECT COUNT(*) FROM dbo.biz_customers);
        SET @cntP = (SELECT COUNT(*) FROM dbo.biz_products);
        PRINT CONCAT('round=', @round, ' time=', FORMAT(SYSDATETIME(), 'HH:mm:ss'),
                     ' orders=', @cntO, ' customers=', @cntC, ' products=', @cntP);
    END

    WAITFOR DELAY @delayStr;
END
GO
