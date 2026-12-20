/*
  Synthetic WideWorldImporters Sales.Orders (sales order headers) cleansing demo.
  Schema reference: microsoft/sql-server-samples, wide-world-importers/wwi-ssdt,
  Sales/Tables/Orders.sql. The companion CSV is invented, not an export of WWI.

  Run in SQL_FMD_FRAMEWORK after load_demo_data setup has registered demo_Sales.Orders.
  Setup also runs this script automatically. It replaces only this demo's rule lists.
  Then run PL_FMD_LOAD_ALL with ScheduleGroupName = Demo Sales Cleansing.
  Rules alone do not generate observations: the loaders write real invocation audits.

  For an optional immediate Error observation, set @IncludeErrorDemo = 1, rerun
  this script and the isolated demo pipeline. Silver will deliberately fail.
  Restore 0, rerun this script, and retry the pipeline to return to the happy path.
  No artificial audit history is inserted or backdated.
*/
SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @Schema NVARCHAR(100) = N'demo_Sales';
DECLARE @Name NVARCHAR(200) = N'Orders';
DECLARE @DataWorkspaceGuid UNIQUEIDENTIFIER = NULL; -- Set only to disambiguate multiple demo environments.
DECLARE @IncludeErrorDemo BIT = 0;

IF (SELECT COUNT(*)
    FROM [integration].[BronzeLayerEntity] B
    JOIN [integration].[Lakehouse] L ON L.[LakehouseId] = B.[LakehouseId]
    WHERE B.[Schema] = @Schema AND B.[Name] = @Name
      AND (@DataWorkspaceGuid IS NULL OR L.[WorkspaceGuid] = @DataWorkspaceGuid)) <> 1
    THROW 50000, 'Expected one demo Bronze entity. Run demo setup or adjust schema/name/workspace.', 1;

DECLARE @BronzeLayerEntityId INT;
DECLARE @LandingzoneEntityId BIGINT;
SELECT @BronzeLayerEntityId = B.[BronzeLayerEntityId],
       @LandingzoneEntityId = B.[LandingzoneEntityId]
FROM [integration].[BronzeLayerEntity] B
JOIN [integration].[Lakehouse] L ON L.[LakehouseId] = B.[LakehouseId]
WHERE B.[Schema] = @Schema AND B.[Name] = @Name
  AND (@DataWorkspaceGuid IS NULL OR L.[WorkspaceGuid] = @DataWorkspaceGuid);

IF (SELECT COUNT(*) FROM [integration].[SilverLayerEntity]
    WHERE [BronzeLayerEntityId] = @BronzeLayerEntityId
      AND [Schema] = @Schema AND [Name] = @Name) <> 1
    THROW 50000, 'Expected one linked demo Silver entity. Run demo setup before configuring rules.', 1;

DECLARE @SilverLayerEntityId INT = (
    SELECT [SilverLayerEntityId] FROM [integration].[SilverLayerEntity]
    WHERE [BronzeLayerEntityId] = @BronzeLayerEntityId
      AND [Schema] = @Schema AND [Name] = @Name);

-- Single ISO formats intentionally work with Spark ANSI parsing; blanks become null first.
DECLARE @BronzeRules NVARCHAR(MAX) = N'[
  {"function":"normalize_text","columns":"CustomerPurchaseOrderNumber","parameters":{"case":"upper","collapse_spaces":true,"empty_as_null":true}},
  {"function":"normalize_text","columns":"Comments;DeliveryInstructions;InternalComments;OrderDate;ExpectedDeliveryDate;PickingCompletedWhen;LastEditedWhen","parameters":{"collapse_spaces":true,"empty_as_null":true}},
  {"function":"fill_nulls","columns":"Comments;DeliveryInstructions;InternalComments","parameters":{"defaults":{"Comments":"No comment provided","DeliveryInstructions":"Standard delivery","InternalComments":"Demo order"}}},
  {"function":"parse_datetime","columns":"OrderDate;ExpectedDeliveryDate","parameters":{"target_type":"date","formats":["yyyy-MM-dd"]}},
  {"function":"parse_datetime","columns":"PickingCompletedWhen;LastEditedWhen","parameters":{"target_type":"timestamp","formats":["yyyy-MM-dd HH:mm:ss"]}}
]';

DECLARE @SilverRules NVARCHAR(MAX) = N'[
  {"function":"normalize_text","columns":"Comments;DeliveryInstructions","parameters":{"case":"title","collapse_spaces":true,"empty_as_null":true}},
  {"function":"fill_nulls","columns":"IsUndersupplyBackordered","parameters":{"defaults":{"IsUndersupplyBackordered":0}}}
]';

DECLARE @BronzeValidationRules NVARCHAR(MAX) = N'[
  {"ordinal":1,"rules":[{"RuleName":"Customer purchase order number present","RuleType":"not_null","Columns":"CustomerPurchaseOrderNumber","Parameters":null}]}
]';

IF @IncludeErrorDemo = 1
    SET @SilverRules = JSON_MODIFY(@SilverRules, 'append $',
        JSON_QUERY(N'{"function":"demo_missing_function","columns":"Comments","parameters":{}}'));

BEGIN TRY
    BEGIN TRANSACTION;

    EXEC [integration].[sp_UpsertBronzeCleansingRule]
        @BronzeLayerEntityId = @BronzeLayerEntityId, @CleansingRules = @BronzeRules;
    EXEC [integration].[sp_UpsertSilverCleansingRule]
        @SilverLayerEntityId = @SilverLayerEntityId, @CleansingRules = @SilverRules;

    EXEC [integration].[sp_UpsertSilverDataQualityRule]
        @SilverLayerEntityId = @SilverLayerEntityId,
        @RuleName = N'Demo order comments present after cleansing',
        @RuleType = N'not_null',
        @Columns = N'Comments;DeliveryInstructions',
        @Severity = N'Warn',
        @Description = N'Explicit validation associated with the Silver text cleansing rule.',
        @IsActive = 1;

    DECLARE @SilverTextRuleId INT = (
        SELECT [DataQualityRuleId]
        FROM [integration].[SilverLayerDataQualityRule]
        WHERE [SilverLayerEntityId] = @SilverLayerEntityId
          AND [RuleName] = N'Demo order comments present after cleansing');
    DECLARE @SilverValidationRules NVARCHAR(MAX) = CONCAT(
        N'[{"ordinal":1,"rules":[{"DataQualityRuleId":',
        @SilverTextRuleId,
        N'}]}]');

    EXEC [integration].[sp_UpsertCleansingObservability]
        @EntityLayer = 'Bronze', @EntityId = @BronzeLayerEntityId, @Enabled = 1,
        @DomainName = N'Sales',
        @ValidationRules = @BronzeValidationRules;
    EXEC [integration].[sp_UpsertCleansingObservability]
        @EntityLayer = 'Silver', @EntityId = @SilverLayerEntityId, @Enabled = 1,
        @DomainName = N'Sales',
        @ValidationRules = @SilverValidationRules;

    EXEC [integration].[sp_UpsertScheduleGroup] @ScheduleGroupName = N'Demo Sales Cleansing';
    EXEC [integration].[sp_UpsertScheduleGroupEntity]
        @LandingzoneEntityId = @LandingzoneEntityId, @ScheduleGroupName = N'Demo Sales Cleansing';

    COMMIT TRANSACTION;
END TRY
BEGIN CATCH
    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;
    THROW;
END CATCH;

SELECT @BronzeLayerEntityId AS [BronzeLayerEntityId],
       @SilverLayerEntityId AS [SilverLayerEntityId],
       N'Demo Sales Cleansing' AS [ScheduleGroupName],
       @IncludeErrorDemo AS [IncludesDeliberateSilverFailure];
