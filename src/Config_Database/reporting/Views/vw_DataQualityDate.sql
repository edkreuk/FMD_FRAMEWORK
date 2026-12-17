CREATE VIEW [reporting].[vw_DataQualityDate]
AS
-- Calendar of full years from the first audit year (or the current database year) to the
-- last audit year (or the current database year).
WITH [Src] AS (
    SELECT CAST([LogDateTime] AS DATE) AS [d] FROM [logging].[DataQualityExecution] WHERE [LogDateTime] IS NOT NULL
    UNION ALL
    SELECT CAST(GETDATE() AS DATE)
),
[Bounds] AS (
    SELECT YEAR(MIN([d])) AS [FirstYear], YEAR(MAX([d])) AS [LastYear] FROM [Src]
),
[Digits] AS (
    SELECT [n] FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) AS V([n])
),
[Tally] AS (
    SELECT A.[n] + 10 * B.[n] + 100 * C.[n] + 1000 * D.[n] AS [n]
    FROM [Digits] A CROSS JOIN [Digits] B CROSS JOIN [Digits] C CROSS JOIN [Digits] D
),
[Years] AS (
    SELECT [FirstYear] + T.[n] AS [Y]
    FROM [Bounds] CROSS JOIN [Tally] T
    WHERE T.[n] < 1000 AND [FirstYear] + T.[n] <= [LastYear]
),
[Days] AS (
    SELECT DATEADD(DAY, T.[n], DATEFROMPARTS(CASE WHEN Y.[Y] BETWEEN 1 AND 9998 THEN Y.[Y] ELSE 2000 END, 1, 1)) AS [d], Y.[Y]
    FROM [Years] Y CROSS JOIN [Tally] T
    WHERE T.[n] < 366
)
SELECT
    [Date]              = D.[d],
    [Year]              = D.[Y],
    [Month]             = CAST(CHOOSE(MONTH(D.[d]), 'January', 'February', 'March', 'April', 'May', 'June',
                                      'July', 'August', 'September', 'October', 'November', 'December') AS VARCHAR(20)),
    [Month Number]      = MONTH(D.[d]),
    [Year Month]        = CAST(CONCAT(D.[Y], '-', RIGHT(CONCAT('0', MONTH(D.[d])), 2)) AS VARCHAR(7)),
    [Year Month Number] = D.[Y] * 100 + MONTH(D.[d])
FROM [Days] D
WHERE YEAR(D.[d]) = D.[Y]

GO