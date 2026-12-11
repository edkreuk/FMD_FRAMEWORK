
    CREATE PROCEDURE [integration].[sp_UpsertSilverDataQualityRule](
         @SilverLayerEntityId INT
        ,@RuleName NVARCHAR(200)
        ,@RuleType NVARCHAR(50)
        ,@Columns NVARCHAR(1000) = NULL
        ,@Parameters NVARCHAR(MAX) = NULL
        ,@Severity NVARCHAR(20) = 'Warn'
        ,@Description NVARCHAR(500) = NULL
        ,@IsActive BIT = 1
)

WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    IF NOT EXISTS(SELECT 1
                  FROM [integration].[SilverLayerEntity]
                  WHERE [SilverLayerEntityId] = @SilverLayerEntityId)
    BEGIN
        THROW 50000, 'SilverLayerEntity not found.', 1;
    END

    IF EXISTS(SELECT 1
              FROM [integration].[SilverLayerDataQualityRule]
              WHERE [SilverLayerEntityId] = @SilverLayerEntityId
                AND [RuleName] = @RuleName)
    BEGIN
        UPDATE [integration].[SilverLayerDataQualityRule]
        SET [RuleType]    = @RuleType
           ,[Columns]     = @Columns
           ,[Parameters]  = @Parameters
           ,[Severity]    = @Severity
           ,[Description] = @Description
           ,[IsActive]    = @IsActive
        WHERE [SilverLayerEntityId] = @SilverLayerEntityId
          AND [RuleName] = @RuleName;
    END
    ELSE
    BEGIN
        INSERT INTO [integration].[SilverLayerDataQualityRule]
               ([SilverLayerEntityId], [RuleName], [RuleType], [Columns], [Parameters], [Severity], [Description], [IsActive])
        VALUES (@SilverLayerEntityId, @RuleName, @RuleType, @Columns, @Parameters, @Severity, @Description, @IsActive);
    END

    SELECT [DataQualityRuleId], [SilverLayerEntityId], [RuleName], [RuleType], [Columns], [Parameters], [Severity], [Description], [IsActive]
    FROM [integration].[SilverLayerDataQualityRule]
    WHERE [SilverLayerEntityId] = @SilverLayerEntityId
      AND [RuleName] = @RuleName;
END

GO
