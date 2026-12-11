
    CREATE PROCEDURE [execution].[sp_GetSilverDataQualityRule](
         @SilverLayerEntityId INT
)

WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    SELECT [DataQualityRuleId]
          ,[RuleName]
          ,[RuleType]
          ,[Columns]
          ,[Parameters]
          ,[Severity]
    FROM [integration].[SilverLayerDataQualityRule]
    WHERE [SilverLayerEntityId] = @SilverLayerEntityId
      AND [IsActive] = 1
    ORDER BY [DataQualityRuleId];
END

GO
