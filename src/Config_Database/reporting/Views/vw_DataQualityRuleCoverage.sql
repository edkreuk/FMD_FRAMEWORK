CREATE VIEW [reporting].[vw_DataQualityRuleCoverage]
AS
-- One row per currently configured rule with its latest recorded observation (all history).
-- Latest = maximum LogDateTime per entity/rule; equal-timestamp rows with different statuses are Ambiguous.
WITH [Obs] AS (
    SELECT [Entity Key], [Rule Key], [Evaluation Time],
        -- A Passed row with an audit issue (e.g. invalid counters) must not look healthy.
        [Status] = CAST(CASE WHEN [Status] = 'Passed' AND [Audit Issue Flag] = 1 THEN 'Unknown' ELSE [Status] END AS VARCHAR(20))
    FROM [reporting].[vw_DataQualityEvaluation]
    WHERE [Entity Key] <> -1 AND [Rule Key] <> -1 AND [Evaluation Time] IS NOT NULL
),
[Latest] AS (
    SELECT [Entity Key], [Rule Key], MAX([Evaluation Time]) AS [LastTime]
    FROM [Obs]
    GROUP BY [Entity Key], [Rule Key]
),
[Snapshot] AS (
    SELECT
        O.[Entity Key], O.[Rule Key], L.[LastTime],
        [LatestStatus] = CASE WHEN COUNT(DISTINCT O.[Status]) > 1 THEN 'Ambiguous' ELSE MIN(O.[Status]) END
    FROM [Obs] O
    INNER JOIN [Latest] L
        ON L.[Entity Key] = O.[Entity Key] AND L.[Rule Key] = O.[Rule Key] AND L.[LastTime] = O.[Evaluation Time]
    GROUP BY O.[Entity Key], O.[Rule Key], L.[LastTime]
),
[Result] AS (
    SELECT
        R.[SilverLayerEntityId], R.[DataQualityRuleId], R.[IsActive],
        [LatestStatus] = COALESCE(S.[LatestStatus], 'Never Evaluated'),
        S.[LastTime]
    FROM [integration].[SilverLayerDataQualityRule] R
    LEFT JOIN [Snapshot] S
        ON S.[Entity Key] = R.[SilverLayerEntityId] AND S.[Rule Key] = R.[DataQualityRuleId]
)
SELECT
    [Entity Key]               = CAST(X.[SilverLayerEntityId] AS BIGINT),
    [Rule Key]                 = CAST(X.[DataQualityRuleId] AS INT),
    [Is Active]                = CAST(X.[IsActive] AS BIT),
    [Latest Status]            = CAST(X.[LatestStatus] AS VARCHAR(20)),
    [Latest Status Order]      = CAST(CASE X.[LatestStatus]
                                    WHEN 'Error' THEN 1
                                    WHEN 'Failed' THEN 2
                                    WHEN 'Quarantined' THEN 3
                                    WHEN 'Warned' THEN 4
                                    WHEN 'Ambiguous' THEN 5
                                    WHEN 'Passed' THEN 7
                                    WHEN 'Never Evaluated' THEN 8
                                    ELSE 6 END AS INT),
    [Last Recorded Evaluation] = X.[LastTime]
FROM [Result] X

GO