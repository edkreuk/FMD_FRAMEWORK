CREATE VIEW [reporting].[vw_DataQualityEvaluation]
AS
-- One row per persisted audit row (identical duplicates are kept). Times are database GETDATE() time.
WITH [Base] AS (
    SELECT
        E.[SilverLayerEntityId],
        E.[DataQualityRuleId],
        E.[LogDateTime],
        E.[RuleName],
        E.[RuleType],
        E.[Severity],
        E.[TotalRows],
        E.[FailedRows],
        E.[PipelineRunGuid],
        E.[Details],
        [StatusLabel] = CASE
            WHEN E.[Status] = 'Passed' THEN 'Passed'
            WHEN E.[Status] = 'Warned' THEN 'Warned'
            WHEN E.[Status] = 'Quarantined' THEN 'Quarantined'
            WHEN E.[Status] = 'Failed' THEN 'Failed'
            WHEN E.[Status] = 'Error' THEN 'Error'
            ELSE COALESCE(NULLIF(LTRIM(RTRIM(E.[Status])), ''), 'Unknown')
        END,
        [IsKnownStatus] = CASE WHEN E.[Status] IN ('Passed', 'Warned', 'Quarantined', 'Failed', 'Error') THEN 1 ELSE 0 END,
        [IsRowRuleType] = CASE WHEN E.[RuleType] IN ('not_null', 'unique', 'range', 'regex', 'accepted_values', 'length', 'custom_expression') THEN 1 ELSE 0 END,
        [IsKnownType] = CASE WHEN E.[RuleType] IN ('not_null', 'unique', 'range', 'regex', 'accepted_values', 'length', 'custom_expression', 'row_count') THEN 1 ELSE 0 END,
        -- A row_count breach is logged as FailedRows = 1 (table level), so it may exceed TotalRows.
        [CountersValid] = CASE
            WHEN E.[TotalRows] IS NULL OR E.[FailedRows] IS NULL OR E.[TotalRows] < 0 OR E.[FailedRows] < 0 THEN 0
            WHEN E.[RuleType] = 'row_count' THEN 1
            WHEN E.[FailedRows] > E.[TotalRows] THEN 0
            ELSE 1
        END
    FROM [logging].[DataQualityExecution] E
),
[Flagged] AS (
    SELECT
        B.*,
        [UsableRowCheck] = CASE WHEN B.[IsRowRuleType] = 1 AND B.[IsKnownStatus] = 1 AND B.[CountersValid] = 1 THEN 1 ELSE 0 END,
        [IssueText] = CONCAT_WS('; ',
            CASE WHEN B.[LogDateTime] IS NULL THEN 'Missing evaluation time' END,
            CASE WHEN B.[SilverLayerEntityId] IS NULL OR B.[DataQualityRuleId] IS NULL THEN 'Missing entity or rule reference' END,
            CASE WHEN B.[IsKnownStatus] = 0 THEN 'Unknown status' END,
            CASE WHEN B.[IsKnownType] = 0 THEN 'Unknown rule type' END,
            CASE WHEN B.[CountersValid] = 0 THEN 'Invalid row counters' END)
    FROM [Base] B
)
SELECT
    [Entity Key]          = CAST(COALESCE(F.[SilverLayerEntityId], -1) AS BIGINT),
    [Rule Key]            = CAST(COALESCE(F.[DataQualityRuleId], -1) AS INT),
    [Evaluation Date]     = CAST(F.[LogDateTime] AS DATE),
    [Evaluation Time]     = F.[LogDateTime],
    [Logged Rule Name]    = CAST(COALESCE(F.[RuleName], 'Unknown') AS NVARCHAR(200)),
    [Rule Type]           = CAST(COALESCE(F.[RuleType], 'Unknown') AS NVARCHAR(50)),
    [Severity]            = CAST(COALESCE(F.[Severity], 'Unknown') AS NVARCHAR(20)),
    [Status]              = CAST(F.[StatusLabel] AS VARCHAR(20)),
    [Total Rows]          = F.[TotalRows],
    [Failed Rows]         = F.[FailedRows],
    [Pipeline Run]        = CAST(COALESCE(CONVERT(VARCHAR(36), F.[PipelineRunGuid]), 'Unknown') AS VARCHAR(36)),
    [Details]             = F.[Details],
    [Row Check Total Rows]  = CASE WHEN F.[UsableRowCheck] = 1 THEN F.[TotalRows] END,
    [Row Check Failed Rows] = CASE WHEN F.[UsableRowCheck] = 1 THEN F.[FailedRows] END,
    [Audit Issue Flag]    = CASE WHEN F.[IssueText] <> '' THEN 1 ELSE 0 END,
    [Audit Issue]         = CAST(COALESCE(NULLIF(F.[IssueText], ''), 'None') AS VARCHAR(200))
FROM [Flagged] F

GO