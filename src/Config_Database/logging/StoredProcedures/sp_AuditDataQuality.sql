
CREATE PROCEDURE [logging].[sp_AuditDataQuality]
     @WorkspaceGuid UNIQUEIDENTIFIER = NULL
    ,@PipelineRunGuid UNIQUEIDENTIFIER = NULL
    ,@NotebookGuid UNIQUEIDENTIFIER = NULL
    ,@SilverLayerEntityId BIGINT = NULL
    ,@DataQualityRuleId INT = NULL
    ,@RuleName NVARCHAR(200) = NULL
    ,@RuleType NVARCHAR(50) = NULL
    ,@Severity NVARCHAR(20) = NULL
    ,@TotalRows BIGINT = NULL
    ,@FailedRows BIGINT = NULL
    ,@Status VARCHAR(20) = NULL -- Passed / Warned / Quarantined / Failed / Error
    ,@Details VARCHAR(8000) = NULL
AS

    INSERT INTO [logging].[DataQualityExecution]
           ([WorkspaceGuid]
           ,[PipelineRunGuid]
           ,[NotebookGuid]
           ,[SilverLayerEntityId]
           ,[DataQualityRuleId]
           ,[RuleName]
           ,[RuleType]
           ,[Severity]
           ,[TotalRows]
           ,[FailedRows]
           ,[Status]
           ,[Details]
           ,[LogDateTime])
     VALUES (
           @WorkspaceGuid,
           @PipelineRunGuid,
           @NotebookGuid,
           @SilverLayerEntityId,
           @DataQualityRuleId,
           @RuleName,
           @RuleType,
           @Severity,
           @TotalRows,
           @FailedRows,
           @Status,
           @Details,
           getdate()
           )

GO
