CREATE VIEW [reporting].[vw_DataQualityEntity]
AS
-- One row per Silver entity, plus entities that only appear in the audit (deleted) and an
-- unknown member (-1) when audit rows carry no entity id.
WITH [Configured] AS (
    SELECT
        [EntityKey]   = SLE.[SilverLayerEntityId],
        [DataSource]  = CAST(COALESCE(DS.[Name], 'Unknown') AS NVARCHAR(100)),
        [Namespace]   = CAST(COALESCE(DS.[Namespace], 'Unknown') AS NVARCHAR(100)),
        [Workspace]   = CAST(COALESCE(W.[Name], 'Unknown') AS NVARCHAR(100)),
        [Lakehouse]   = CAST(COALESCE(LH.[Name], 'Unknown') AS NVARCHAR(100)),
        [SchemaName]  = CAST(COALESCE(NULLIF(LTRIM(RTRIM(SLE.[Schema])), ''), 'Unknown') AS NVARCHAR(100)),
        [TableName]   = CAST(COALESCE(NULLIF(LTRIM(RTRIM(SLE.[Name])), ''), 'Unknown') AS NVARCHAR(200)),
        [HasSchema]   = CASE WHEN NULLIF(LTRIM(RTRIM(SLE.[Schema])), '') IS NULL THEN 0 ELSE 1 END,
        [IsActive]    = CAST(CASE WHEN SLE.[IsActive] = 1 THEN 1 ELSE 0 END AS BIT)
    FROM [integration].[SilverLayerEntity] SLE
    LEFT JOIN [integration].[BronzeLayerEntity] BLE ON BLE.[BronzeLayerEntityId] = SLE.[BronzeLayerEntityId]
    LEFT JOIN [integration].[LandingzoneEntity] LZE ON LZE.[LandingzoneEntityId] = BLE.[LandingzoneEntityId]
    LEFT JOIN [integration].[DataSource] DS ON DS.[DataSourceId] = LZE.[DataSourceId]
    LEFT JOIN [integration].[Lakehouse] LH ON LH.[LakehouseId] = SLE.[LakehouseId]
    LEFT JOIN [integration].[Workspace] W ON W.[WorkspaceGuid] = LH.[WorkspaceGuid]
),
[Members] AS (
    SELECT
        [EntityKey], [DataSource], [Namespace], [Workspace], [Lakehouse], [SchemaName], [TableName], [IsActive],
        [BaseLabel] = CAST(
            CASE WHEN [HasSchema] = 1 THEN [SchemaName] + '.' ELSE '' END + [TableName]
            + ' (' + [DataSource] + ' | ' + [Lakehouse] + ' | ' + [Workspace] + ')' AS NVARCHAR(500))
    FROM [Configured]
    UNION ALL
    SELECT
        A.[SilverLayerEntityId], N'Unknown', N'Unknown', N'Unknown', N'Unknown', N'Unknown', N'Unknown', CAST(0 AS BIT),
        CAST(N'Unknown entity #' + CAST(A.[SilverLayerEntityId] AS NVARCHAR(20)) + N' (not in current inventory)' AS NVARCHAR(500))
    FROM (
        SELECT DISTINCT E.[SilverLayerEntityId]
        FROM [logging].[DataQualityExecution] E
        WHERE E.[SilverLayerEntityId] IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM [integration].[SilverLayerEntity] S WHERE S.[SilverLayerEntityId] = E.[SilverLayerEntityId])
    ) A
    UNION ALL
    SELECT CAST(-1 AS BIGINT), N'Unknown', N'Unknown', N'Unknown', N'Unknown', N'Unknown', N'Unknown', CAST(0 AS BIT),
        CAST(N'Unknown entity (no entity recorded)' AS NVARCHAR(500))
    WHERE EXISTS (SELECT 1 FROM [logging].[DataQualityExecution] WHERE [SilverLayerEntityId] IS NULL)
)
SELECT
    [Entity Key]  = M.[EntityKey],
    [Entity]      = CAST(CASE WHEN COUNT(*) OVER (PARTITION BY M.[BaseLabel]) > 1
                              THEN M.[BaseLabel] + N' #' + CAST(M.[EntityKey] AS NVARCHAR(20))
                              ELSE M.[BaseLabel] END AS NVARCHAR(600)),
    [Data Source] = M.[DataSource],
    [Namespace]   = M.[Namespace],
    [Workspace]   = M.[Workspace],
    [Lakehouse]   = M.[Lakehouse],
    [Schema]      = M.[SchemaName],
    [Table]       = M.[TableName],
    [Is Active]   = M.[IsActive]
FROM [Members] M

GO