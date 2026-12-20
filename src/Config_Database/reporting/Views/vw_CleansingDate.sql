CREATE VIEW [reporting].[vw_CleansingDate]
AS
WITH [Bounds] AS (
    SELECT [FirstYear] = YEAR(MIN([d])), [LastYear] = YEAR(MAX([d]))
    FROM (
        SELECT CAST([LogDateTime] AS DATE) AS [d] FROM [logging].[CleansingExecution]
        UNION ALL
        SELECT CAST(GETDATE() AS DATE)
    ) S
),
[Digits] AS (
    SELECT [n] FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) V([n])
),
[Numbers] AS (
    SELECT A.[n] + 10 * B.[n] + 100 * C.[n] + 1000 * D.[n] AS [n]
    FROM [Digits] A CROSS JOIN [Digits] B CROSS JOIN [Digits] C CROSS JOIN [Digits] D
),
[Days] AS (
    SELECT [d] = DATEADD(DAY, N.[n], DATEFROMPARTS(
               CASE WHEN B.[FirstYear] + Y.[n] BETWEEN 1 AND 9998 THEN B.[FirstYear] + Y.[n] ELSE 2000 END, 1, 1)),
           [y] = B.[FirstYear] + Y.[n]
    FROM [Bounds] B CROSS JOIN [Numbers] Y CROSS JOIN [Numbers] N
    WHERE B.[FirstYear] + Y.[n] <= B.[LastYear] AND N.[n] < 366
      AND B.[FirstYear] + Y.[n] < 9999
)
SELECT
    [Date] = [d],
    [Year] = YEAR([d]),
    [Month] = CAST(CHOOSE(MONTH([d]), 'January', 'February', 'March', 'April', 'May', 'June',
                        'July', 'August', 'September', 'October', 'November', 'December') AS VARCHAR(20)),
    [Month Number] = MONTH([d]),
    [Year Month] = CAST(CONCAT(YEAR([d]), '-', RIGHT(CONCAT('0', MONTH([d])), 2)) AS VARCHAR(7)),
    [Year Month Number] = YEAR([d]) * 100 + MONTH([d])
FROM [Days]
WHERE YEAR([d]) = [y]

GO
