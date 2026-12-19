CREATE PROCEDURE [execution].[sp_GetBronzeCleansingRule](
         @BronzeLayerEntityId INT
)

WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @OutputTable TABLE (CleansingRules NVARCHAR(MAX));

    IF NOT EXISTS(SELECT 1
                  FROM [integration].[BronzeLayerEntity]
                  WHERE [BronzeLayerEntityId] = @BronzeLayerEntityId)

    BEGIN
        THROW 50000, 'BronzeLayerEntity not found.', 1;
    END

    ELSE
    BEGIN
       SELECT E.[CleansingRules],
              [ObservabilityEnabled] = COALESCE(O.[Enabled], CAST(0 AS BIT)),
              [DomainName] = O.[DomainName],
              [ValidationRules] = COALESCE(O.[ValidationRules], N'[]'),
              [PrimaryKeys] = E.[PrimaryKeys]
       FROM [integration].[BronzeLayerEntity] E
       LEFT JOIN [integration].[CleansingObservability] O
         ON O.[EntityLayer] = 'Bronze'
        AND O.[EntityId] = E.[BronzeLayerEntityId]
       WHERE E.[BronzeLayerEntityId] = @BronzeLayerEntityId;
    END

    SELECT CleansingRules FROM @OutputTable;
END

GO

