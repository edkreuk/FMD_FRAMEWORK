CREATE PROCEDURE [integration].[sp_UpsertCleansingObservability]
    @EntityLayer VARCHAR(10),
    @EntityId BIGINT,
    @Enabled BIT = 1,
    @DomainName NVARCHAR(200),
    @ValidationRules NVARCHAR(MAX) = N'[]'
WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    IF NULLIF(LTRIM(RTRIM(@EntityLayer)), '') IS NULL
        OR @EntityLayer NOT IN ('Bronze', 'Silver')
        THROW 50000, 'EntityLayer must be Bronze or Silver.', 1;

    IF NULLIF(LTRIM(RTRIM(@DomainName)), '') IS NULL
        THROW 50000, 'DomainName is required.', 1;

    IF ISJSON(@ValidationRules) <> 1
        THROW 50000, 'ValidationRules must be valid JSON.', 1;

    IF LEFT(LTRIM(@ValidationRules), 1) <> N'['
        THROW 50000, 'ValidationRules must be a JSON array.', 1;

    IF @EntityLayer = 'Bronze' AND NOT EXISTS (
        SELECT 1 FROM [integration].[BronzeLayerEntity] WHERE [BronzeLayerEntityId] = @EntityId)
        THROW 50000, 'BronzeLayerEntity not found.', 1;

    IF @EntityLayer = 'Silver' AND NOT EXISTS (
        SELECT 1 FROM [integration].[SilverLayerEntity] WHERE [SilverLayerEntityId] = @EntityId)
        THROW 50000, 'SilverLayerEntity not found.', 1;

    IF EXISTS (
        SELECT 1 FROM [integration].[CleansingObservability]
        WHERE [EntityLayer] = @EntityLayer AND [EntityId] = @EntityId)
    BEGIN
        UPDATE [integration].[CleansingObservability]
        SET [Enabled] = @Enabled,
            [DomainName] = @DomainName,
            [ValidationRules] = @ValidationRules,
            [UpdatedAt] = GETUTCDATE()
        WHERE [EntityLayer] = @EntityLayer AND [EntityId] = @EntityId;
    END
    ELSE
    BEGIN
        INSERT INTO [integration].[CleansingObservability]
            ([EntityLayer], [EntityId], [Enabled], [DomainName], [ValidationRules])
        VALUES
            (@EntityLayer, @EntityId, @Enabled, @DomainName, @ValidationRules);
    END

    SELECT [CleansingObservabilityId], [EntityLayer], [EntityId], [Enabled],
           [DomainName], [ValidationRules], [UpdatedAt]
    FROM [integration].[CleansingObservability]
    WHERE [EntityLayer] = @EntityLayer AND [EntityId] = @EntityId;
END

GO
