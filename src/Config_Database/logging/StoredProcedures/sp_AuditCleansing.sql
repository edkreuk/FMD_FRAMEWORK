CREATE PROCEDURE [logging].[sp_AuditCleansing]
    @EntityLayer VARCHAR(10),
    @RuleOrdinal INT,
    @ConfigurationHash CHAR(64),
    @RuleJson NVARCHAR(MAX),
    @Status VARCHAR(20),
    @DurationMs BIGINT,
    @WorkspaceGuid UNIQUEIDENTIFIER = NULL,
    @PipelineRunGuid UNIQUEIDENTIFIER = NULL,
    @NotebookGuid UNIQUEIDENTIFIER = NULL,
    @EntityId BIGINT = NULL,
    @FunctionName NVARCHAR(200) = NULL,
    @ConfiguredColumns NVARCHAR(MAX) = NULL,
    @Parameters NVARCHAR(MAX) = NULL,
    @Details NVARCHAR(MAX) = NULL
WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO [logging].[CleansingExecution]
        ([WorkspaceGuid], [PipelineRunGuid], [NotebookGuid], [EntityLayer], [EntityId],
         [RuleOrdinal], [ConfigurationHash], [RuleJson], [FunctionName], [ConfiguredColumns],
         [Parameters], [Status], [DurationMs], [Details])
    VALUES
        (@WorkspaceGuid, @PipelineRunGuid, @NotebookGuid, @EntityLayer, @EntityId,
         @RuleOrdinal, @ConfigurationHash, @RuleJson, @FunctionName, @ConfiguredColumns,
         @Parameters, @Status, @DurationMs, @Details);
END

GO
