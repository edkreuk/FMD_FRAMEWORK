CREATE VIEW [reporting].[vw_CleansingEntity]
AS
WITH [Configured] AS (
    SELECT [Layer] = CAST('Bronze' AS VARCHAR(10)), [EntityId] = B.[BronzeLayerEntityId],
        B.[Schema], B.[Name], B.[LakehouseId], B.[IsActive], B.[LandingzoneEntityId]
    FROM [integration].[BronzeLayerEntity] B
    UNION ALL
    SELECT 'Silver', S.[SilverLayerEntityId], S.[Schema], S.[Name], S.[LakehouseId],
        S.[IsActive], B.[LandingzoneEntityId]
    FROM [integration].[SilverLayerEntity] S
    LEFT JOIN [integration].[BronzeLayerEntity] B ON B.[BronzeLayerEntityId] = S.[BronzeLayerEntityId]
),
[Members] AS (
    SELECT C.[Layer], C.[EntityId], C.[Schema], C.[Name], C.[IsActive],
        [DataSource] = DS.[Name], [Lakehouse] = LH.[Name], [Workspace] = W.[Name]
    FROM [Configured] C
    LEFT JOIN [integration].[LandingzoneEntity] L ON L.[LandingzoneEntityId] = C.[LandingzoneEntityId]
    LEFT JOIN [integration].[DataSource] DS ON DS.[DataSourceId] = L.[DataSourceId]
    LEFT JOIN [integration].[Lakehouse] LH ON LH.[LakehouseId] = C.[LakehouseId]
    LEFT JOIN [integration].[Workspace] W ON W.[WorkspaceGuid] = LH.[WorkspaceGuid]
    UNION ALL
    SELECT DISTINCT E.[EntityLayer], E.[EntityId], NULL, N'Unknown / removed entity', CAST(0 AS BIT),
        NULL, NULL, NULL
    FROM [logging].[CleansingExecution] E
    WHERE NOT EXISTS (SELECT 1 FROM [Configured] C
                      WHERE C.[Layer] = E.[EntityLayer] AND C.[EntityId] = E.[EntityId])
)
SELECT
    [Entity Key] = CAST(CONCAT(M.[Layer], ':', COALESCE(CAST(M.[EntityId] AS VARCHAR(20)), 'Unknown')) AS VARCHAR(40)),
    [Entity] = CAST(CONCAT(CASE WHEN NULLIF(M.[Schema], '') IS NOT NULL THEN M.[Schema] + '.' ELSE '' END,
                         M.[Name], ' (', COALESCE(M.[DataSource], 'Unknown'), ' | ',
                         COALESCE(M.[Lakehouse], 'Unknown'), ' | ', COALESCE(M.[Workspace], 'Unknown'),
                         ' | ', M.[Layer], ':', COALESCE(CAST(M.[EntityId] AS VARCHAR(20)), 'Unknown'), ')') AS NVARCHAR(600)),
    [Layer] = M.[Layer],
    [Data Source] = CAST(COALESCE(M.[DataSource], 'Unknown') AS NVARCHAR(100)),
    [Lakehouse] = CAST(COALESCE(M.[Lakehouse], 'Unknown') AS NVARCHAR(100)),
    [Workspace] = CAST(COALESCE(M.[Workspace], 'Unknown') AS NVARCHAR(100)),
    [Is Active] = M.[IsActive]
FROM [Members] M

GO
