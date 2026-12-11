-- Run as the setup DBA in the source database after enabling CDC.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE database_id = DB_ID() AND is_cdc_enabled = 1)
    THROW 51000, 'Enable CDC in the source database before installing the marker.', 1;

IF DATABASEPROPERTYEX(DB_NAME(), 'Updateability') <> 'READ_WRITE'
    THROW 51000, 'Install the marker on the writable SQL Server primary.', 1;

IF DATABASE_PRINCIPAL_ID(N'data_replicator_cdc_reader') IS NULL
    CREATE ROLE [data_replicator_cdc_reader];

IF OBJECT_ID(N'dbo.DataReplicatorMarker', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.DataReplicatorMarker (
        Token uniqueidentifier NOT NULL CONSTRAINT PK_DataReplicatorMarker PRIMARY KEY,
        CreatedAt datetime2(3) NOT NULL CONSTRAINT DF_DataReplicatorMarker_CreatedAt DEFAULT SYSUTCDATETIME()
    );
END;

IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = N'dbo_DataReplicatorMarker')
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name = N'DataReplicatorMarker',
        @capture_instance = N'dbo_DataReplicatorMarker',
        @role_name = N'data_replicator_cdc_reader',
        @captured_column_list = N'Token',
        @supports_net_changes = 0;
END;

GRANT SELECT, INSERT, DELETE ON OBJECT::dbo.DataReplicatorMarker TO [data_replicator_cdc_reader];
GRANT SELECT ON OBJECT::cdc.dbo_DataReplicatorMarker_CT TO [data_replicator_cdc_reader];
GRANT SELECT ON OBJECT::cdc.change_tables TO [data_replicator_cdc_reader];
GRANT SELECT ON OBJECT::cdc.captured_columns TO [data_replicator_cdc_reader];
GRANT SELECT ON OBJECT::cdc.ddl_history TO [data_replicator_cdc_reader];
GRANT SELECT ON OBJECT::cdc.lsn_time_mapping TO [data_replicator_cdc_reader];
