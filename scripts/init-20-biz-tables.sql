-- ============================================================
-- mssql-log-sync 演示：20 张不同业务表（DDL）
-- 用法：docker cp scripts/init-20-biz-tables.sql mssql-2019:/tmp/ && \
--       docker exec mssql-2019 /opt/mssql-tools18/bin/sqlcmd -C -S localhost \
--         -U sa -P 'Test@123456' -i /tmp/init-20-biz-tables.sql
-- 幂等：可重复执行（存在则跳过）
-- ============================================================
USE LogSyncTest;
GO
IF DB_ID('LogSyncTest') IS NULL
BEGIN
    CREATE DATABASE LogSyncTest;
    ALTER DATABASE LogSyncTest SET RECOVERY FULL;
END
GO
USE LogSyncTest;
GO

IF OBJECT_ID('dbo.biz_orders','U') IS NULL
CREATE TABLE dbo.biz_orders (
    order_id    BIGINT IDENTITY(1,1) PRIMARY KEY,
    order_no    NVARCHAR(32) NOT NULL,
    customer_id INT NOT NULL,
    amount      DECIMAL(12,2) NOT NULL,
    status      TINYINT NOT NULL DEFAULT 0,          -- 0新单 1已付 2已发 3完成 4取消
    is_paid     BIT NOT NULL DEFAULT 0,
    is_shipped  BIT NOT NULL DEFAULT 0,
    created_at  DATETIME2(7) NOT NULL DEFAULT SYSDATETIME()
);
GO
IF OBJECT_ID('dbo.biz_customers','U') IS NULL
CREATE TABLE dbo.biz_customers (
    customer_id INT IDENTITY(1,1) PRIMARY KEY,
    name        NVARCHAR(64) NOT NULL,
    email       NVARCHAR(128) NULL,
    phone       NVARCHAR(20) NULL,
    level       TINYINT NOT NULL DEFAULT 1,
    balance     DECIMAL(10,2) NOT NULL DEFAULT 0,
    is_vip      BIT NOT NULL DEFAULT 0,
    is_blocked  BIT NOT NULL DEFAULT 0,
    created_at  DATETIME2 NOT NULL DEFAULT SYSDATETIME()
);
GO
IF OBJECT_ID('dbo.biz_products','U') IS NULL
CREATE TABLE dbo.biz_products (
    product_id  INT IDENTITY(1,1) PRIMARY KEY,
    sku         NVARCHAR(32) NOT NULL,
    name        NVARCHAR(128) NOT NULL,
    category_id INT NOT NULL,
    price       DECIMAL(10,2) NOT NULL,
    cost        DECIMAL(10,2) NOT NULL,
    stock_qty   INT NOT NULL DEFAULT 0,
    is_active   BIT NOT NULL DEFAULT 1,
    is_deleted  BIT NOT NULL DEFAULT 0,
    updated_at  DATETIME2 NOT NULL DEFAULT SYSDATETIME()
);
GO
IF OBJECT_ID('dbo.biz_categories','U') IS NULL
CREATE TABLE dbo.biz_categories (
    category_id INT IDENTITY(1,1) PRIMARY KEY,
    parent_id   INT NULL,
    name        NVARCHAR(64) NOT NULL,
    sort_order  INT NOT NULL DEFAULT 0,
    is_active   BIT NOT NULL DEFAULT 1
);
GO
IF OBJECT_ID('dbo.biz_inventory','U') IS NULL
CREATE TABLE dbo.biz_inventory (
    inv_id       BIGINT IDENTITY(1,1) PRIMARY KEY,
    product_id   INT NOT NULL,
    warehouse_id INT NOT NULL,
    qty          INT NOT NULL DEFAULT 0,
    reserved_qty INT NOT NULL DEFAULT 0,
    last_checked DATETIME2 NOT NULL DEFAULT SYSDATETIME()
);
GO
IF OBJECT_ID('dbo.biz_order_items','U') IS NULL
CREATE TABLE dbo.biz_order_items (
    item_id    BIGINT IDENTITY(1,1) PRIMARY KEY,
    order_id   BIGINT NOT NULL,
    product_id INT NOT NULL,
    qty        INT NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    discount   DECIMAL(5,2) NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_payments','U') IS NULL
CREATE TABLE dbo.biz_payments (
    payment_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    order_id   BIGINT NOT NULL,
    pay_no     NVARCHAR(32) NOT NULL,
    method     TINYINT NOT NULL,                     -- 1微信 2支付宝 3银行卡
    amount     DECIMAL(12,2) NOT NULL,
    paid_at    DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
    txn_id     UNIQUEIDENTIFIER NOT NULL DEFAULT NEWID()
);
GO
IF OBJECT_ID('dbo.biz_refunds','U') IS NULL
CREATE TABLE dbo.biz_refunds (
    refund_id   BIGINT IDENTITY(1,1) PRIMARY KEY,
    payment_id  BIGINT NOT NULL,
    order_id    BIGINT NOT NULL,
    amount      DECIMAL(12,2) NOT NULL,
    reason      NVARCHAR(200) NULL,
    refunded_at DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
    is_approved BIT NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_shipping','U') IS NULL
CREATE TABLE dbo.biz_shipping (
    ship_id      BIGINT IDENTITY(1,1) PRIMARY KEY,
    order_id     BIGINT NOT NULL,
    carrier      NVARCHAR(32) NOT NULL,
    tracking_no  NVARCHAR(64) NOT NULL,
    status       TINYINT NOT NULL DEFAULT 0,         -- 0待发 1运输 2已签收
    shipped_at   DATETIME2 NULL,
    delivered_at DATETIME2 NULL
);
GO
IF OBJECT_ID('dbo.biz_reviews','U') IS NULL
CREATE TABLE dbo.biz_reviews (
    review_id   BIGINT IDENTITY(1,1) PRIMARY KEY,
    product_id  INT NOT NULL,
    customer_id INT NOT NULL,
    rating      TINYINT NOT NULL,                    -- 1-5
    content     NVARCHAR(500) NULL,
    created_at  DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
    is_verified BIT NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_campaigns','U') IS NULL
CREATE TABLE dbo.biz_campaigns (
    campaign_id INT IDENTITY(1,1) PRIMARY KEY,
    name        NVARCHAR(64) NOT NULL,
    start_at    DATETIME2 NOT NULL,
    end_at      DATETIME2 NOT NULL,
    budget      DECIMAL(12,2) NOT NULL,
    spent       DECIMAL(12,2) NOT NULL DEFAULT 0,
    is_active   BIT NOT NULL DEFAULT 1,
    is_deleted  BIT NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_coupons','U') IS NULL
CREATE TABLE dbo.biz_coupons (
    coupon_id   INT IDENTITY(1,1) PRIMARY KEY,
    code        NVARCHAR(32) NOT NULL,
    type        TINYINT NOT NULL,                    -- 1满减 2折扣
    value       DECIMAL(10,2) NOT NULL,
    min_amount  DECIMAL(10,2) NOT NULL DEFAULT 0,
    expires_at  DATETIME2 NOT NULL,
    issued_qty  INT NOT NULL DEFAULT 0,
    used_qty    INT NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_coupon_usage','U') IS NULL
CREATE TABLE dbo.biz_coupon_usage (
    usage_id    BIGINT IDENTITY(1,1) PRIMARY KEY,
    coupon_id   INT NOT NULL,
    customer_id INT NOT NULL,
    order_id    BIGINT NOT NULL,
    used_at     DATETIME2 NOT NULL DEFAULT SYSDATETIME()
);
GO
IF OBJECT_ID('dbo.biz_warehouses','U') IS NULL
CREATE TABLE dbo.biz_warehouses (
    warehouse_id INT IDENTITY(1,1) PRIMARY KEY,
    name         NVARCHAR(64) NOT NULL,
    city         NVARCHAR(32) NOT NULL,
    region       NVARCHAR(32) NOT NULL,
    is_active    BIT NOT NULL DEFAULT 1,
    capacity     INT NOT NULL DEFAULT 100000
);
GO
IF OBJECT_ID('dbo.biz_suppliers','U') IS NULL
CREATE TABLE dbo.biz_suppliers (
    supplier_id INT IDENTITY(1,1) PRIMARY KEY,
    name        NVARCHAR(64) NOT NULL,
    contact     NVARCHAR(32) NULL,
    phone       NVARCHAR(20) NULL,
    rating      TINYINT NOT NULL DEFAULT 3,
    is_active   BIT NOT NULL DEFAULT 1
);
GO
IF OBJECT_ID('dbo.biz_purchase_orders','U') IS NULL
CREATE TABLE dbo.biz_purchase_orders (
    po_id       BIGINT IDENTITY(1,1) PRIMARY KEY,
    supplier_id INT NOT NULL,
    warehouse_id INT NOT NULL,
    po_no       NVARCHAR(32) NOT NULL,
    total       DECIMAL(12,2) NOT NULL,
    status      TINYINT NOT NULL DEFAULT 0,          -- 0待审 1已下 2部分到货 3完成
    ordered_at  DATETIME2 NOT NULL DEFAULT SYSDATETIME(),
    received_at DATETIME2 NULL
);
GO
IF OBJECT_ID('dbo.biz_sales_targets','U') IS NULL
CREATE TABLE dbo.biz_sales_targets (
    target_id     INT IDENTITY(1,1) PRIMARY KEY,
    year          SMALLINT NOT NULL,
    month         TINYINT NOT NULL,
    category_id   INT NOT NULL,
    target_amount DECIMAL(12,2) NOT NULL,
    achieved      DECIMAL(12,2) NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_employees','U') IS NULL
CREATE TABLE dbo.biz_employees (
    emp_id      INT IDENTITY(1,1) PRIMARY KEY,
    dept_id     INT NOT NULL,
    name        NVARCHAR(32) NOT NULL,
    title       NVARCHAR(32) NULL,
    salary      DECIMAL(10,2) NOT NULL,
    hired_at    DATE NOT NULL,
    is_active   BIT NOT NULL DEFAULT 1,
    is_manager  BIT NOT NULL DEFAULT 0,
    is_probation BIT NOT NULL DEFAULT 0
);
GO
IF OBJECT_ID('dbo.biz_departments','U') IS NULL
CREATE TABLE dbo.biz_departments (
    dept_id   INT IDENTITY(1,1) PRIMARY KEY,
    parent_id INT NULL,
    name      NVARCHAR(64) NOT NULL,
    budget    DECIMAL(12,2) NOT NULL DEFAULT 0,
    headcount INT NOT NULL DEFAULT 0,
    is_active BIT NOT NULL DEFAULT 1
);
GO
IF OBJECT_ID('dbo.biz_audit_logs','U') IS NULL
CREATE TABLE dbo.biz_audit_logs (
    log_id    BIGINT IDENTITY(1,1) PRIMARY KEY,
    table_name NVARCHAR(64) NOT NULL,
    op        NVARCHAR(16) NOT NULL,
    row_key   NVARCHAR(64) NOT NULL,
    old_value NVARCHAR(MAX) NULL,
    new_value NVARCHAR(MAX) NULL,
    operator  NVARCHAR(32) NULL,
    log_time  DATETIMEOFFSET NOT NULL DEFAULT SYSDATETIMEOFFSET()
);
GO
-- 种子数据：分类 / 仓库 / 部门 / 供应商
IF NOT EXISTS (SELECT 1 FROM dbo.biz_categories) INSERT INTO dbo.biz_categories (parent_id,name,sort_order) VALUES (NULL,N'数码',1),(NULL,N'服饰',2),(1,N'手机',10),(1,N'电脑',11),(2,N'男装',20),(2,N'女装',21);
IF NOT EXISTS (SELECT 1 FROM dbo.biz_warehouses) INSERT INTO dbo.biz_warehouses (name,city,region) VALUES (N'北京主仓',N'北京',N'华北'),(N'上海仓',N'上海',N'华东'),(N'广州仓',N'广州',N'华南');
IF NOT EXISTS (SELECT 1 FROM dbo.biz_departments) INSERT INTO dbo.biz_departments (parent_id,name,budget,headcount) VALUES (NULL,N'运营部',1000000,20),(NULL,N'技术部',2000000,50),(1,N'电商组',500000,10);
IF NOT EXISTS (SELECT 1 FROM dbo.biz_suppliers) INSERT INTO dbo.biz_suppliers (name,contact,phone,rating) VALUES (N'华南电子',N'张工',N'13800000001',5),(N'沪上服饰',N'李工',N'13800000002',4);
SELECT 'tables' AS k, COUNT(*) AS v FROM sys.tables WHERE name LIKE 'biz_%';
GO
