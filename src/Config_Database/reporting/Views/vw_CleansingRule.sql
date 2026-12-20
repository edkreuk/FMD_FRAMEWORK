CREATE VIEW [reporting].[vw_CleansingRule]
AS
WITH [Ranked] AS (
    SELECT E.*,
        ROW_NUMBER() OVER (
            PARTITION BY E.[EntityLayer], E.[EntityId], E.[RuleOrdinal], E.[ConfigurationHash]
            ORDER BY E.[CleansingExecutionId] DESC) AS [rn]
    FROM [logging].[CleansingExecution] E
)
SELECT
    [Rule Key] = CAST(CONCAT(E.[EntityLayer], ':', COALESCE(CAST(E.[EntityId] AS VARCHAR(20)), 'Unknown'),
                            ':', E.[RuleOrdinal], ':', E.[ConfigurationHash]) AS VARCHAR(120)),
    [Function] = COALESCE(NULLIF(E.[FunctionName], ''), N'Invalid configuration'),
    [Rule Ordinal] = E.[RuleOrdinal],
    [Configuration Hash] = E.[ConfigurationHash],
    [Rule Configuration] = E.[RuleJson]
FROM [Ranked] E
WHERE E.[rn] = 1

GO
