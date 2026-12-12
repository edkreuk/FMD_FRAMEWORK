CREATE VIEW [reporting].[vw_DataQualityRule]
AS
-- One row per rule id: current rules, rule ids that only appear in the audit, and an
-- unknown member (-1) when audit rows carry no rule id.
WITH [Configured] AS (
    SELECT
        [RuleKey]     = R.[DataQualityRuleId],
        [BaseLabel]   = CAST(R.[RuleName] + N' - '
                          + COALESCE(NULLIF(LTRIM(RTRIM(S.[Schema])), '') + N'.', N'')
                          + COALESCE(NULLIF(LTRIM(RTRIM(S.[Name])), ''), N'Unknown table') AS NVARCHAR(600)),
        [Description] = CAST(R.[Description] AS NVARCHAR(500)),
        [Columns]     = CAST(R.[Columns] AS NVARCHAR(1000))
    FROM [integration].[SilverLayerDataQualityRule] R
    LEFT JOIN [integration].[SilverLayerEntity] S ON S.[SilverLayerEntityId] = R.[SilverLayerEntityId]
),
[AuditOnly] AS (
    SELECT
        [RuleKey] = X.[DataQualityRuleId],
        [BaseLabel] = CAST(COALESCE(X.[RuleName], N'Unknown') + N' (removed rule #' + CAST(X.[DataQualityRuleId] AS NVARCHAR(20)) + N')' AS NVARCHAR(600)),
        [Description] = CAST(N'Rule is no longer configured; name taken from its latest audit row.' AS NVARCHAR(500)),
        [Columns] = CAST(NULL AS NVARCHAR(1000))
    FROM (
        SELECT E.[DataQualityRuleId], E.[RuleName],
               ROW_NUMBER() OVER (PARTITION BY E.[DataQualityRuleId] ORDER BY E.[LogDateTime] DESC, E.[RuleName]) AS [rn]
        FROM [logging].[DataQualityExecution] E
        WHERE E.[DataQualityRuleId] IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM [integration].[SilverLayerDataQualityRule] R WHERE R.[DataQualityRuleId] = E.[DataQualityRuleId])
    ) X
    WHERE X.[rn] = 1
),
[Members] AS (
    SELECT [RuleKey], [BaseLabel], [Description], [Columns] FROM [Configured]
    UNION ALL
    SELECT [RuleKey], [BaseLabel], [Description], [Columns] FROM [AuditOnly]
    UNION ALL
    SELECT -1, N'Unknown rule (no rule recorded)', N'Audit rows without a rule id.', NULL
    WHERE EXISTS (SELECT 1 FROM [logging].[DataQualityExecution] WHERE [DataQualityRuleId] IS NULL)
)
SELECT
    [Rule Key]    = CAST(M.[RuleKey] AS INT),
    [Rule]        = CAST(CASE WHEN COUNT(*) OVER (PARTITION BY M.[BaseLabel]) > 1
                              THEN M.[BaseLabel] + N' #' + CAST(M.[RuleKey] AS NVARCHAR(20))
                              ELSE M.[BaseLabel] END AS NVARCHAR(700)),
    [Description] = M.[Description],
    [Columns]     = M.[Columns]
FROM [Members] M

GO