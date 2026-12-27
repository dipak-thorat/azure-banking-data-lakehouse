-- Own Azure SQL; one immutable folder is one batch. Never replace a completed folder.
IF OBJECT_ID('dbo.file_batch','U') IS NULL
    CREATE TABLE dbo.file_batch(batch_id varchar(128) PRIMARY KEY, completed_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME());
GO
CREATE OR ALTER PROCEDURE dbo.commit_file_batch @batch_id varchar(128)
AS
BEGIN
    SET NOCOUNT ON;
    IF NOT EXISTS(SELECT 1 FROM dbo.file_batch WHERE batch_id=@batch_id)
        INSERT dbo.file_batch(batch_id) VALUES(@batch_id);
END;
GO
CREATE OR ALTER PROCEDURE dbo.get_file_batch @batch_id varchar(128)
AS
BEGIN
 SET NOCOUNT ON;
 SELECT CASE WHEN EXISTS(SELECT 1 FROM dbo.file_batch WHERE batch_id=@batch_id) THEN 1 ELSE 0 END AS completed;
END;
GO
