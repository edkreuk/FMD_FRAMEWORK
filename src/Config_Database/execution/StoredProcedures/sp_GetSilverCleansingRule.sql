CREATE PROCEDURE [execution].[sp_GetSilverCleansingRule](
         @SilverLayerEntityId INT
)

WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @OutputTable TABLE (CleansingRules NVARCHAR(MAX));

    IF NOT EXISTS(SELECT 1
                  FROM [integration].[SilverLayerEntity]
                  WHERE [SilverLayerEntityId] = @SilverLayerEntityId)

    BEGIN
        THROW 50000, 'SilverLayerEntity not found.', 1;
    END

    ELSE
    BEGIN
       SELECT E.[CleansingRules],
              [ObservabilityEnabled] = COALESCE(O.[Enabled], CAST(0 AS BIT)),
              [DomainName] = O.[DomainName],
              [ValidationRules] = COALESCE(O.[ValidationRules], N'[]'),
              [PrimaryKeys] = B.[PrimaryKeys]
       FROM [integration].[SilverLayerEntity] E
       JOIN [integration].[BronzeLayerEntity] B
         ON B.[BronzeLayerEntityId] = E.[BronzeLayerEntityId]
       LEFT JOIN [integration].[CleansingObservability] O
         ON O.[EntityLayer] = 'Silver'
        AND O.[EntityId] = E.[SilverLayerEntityId]
       WHERE E.[SilverLayerEntityId] = @SilverLayerEntityId;
    END

    SELECT CleansingRules FROM @OutputTable;
END

GO

