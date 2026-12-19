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
    @Details NVARCHAR(MAX) = NULL,
    @DomainName NVARCHAR(200) = NULL,
    @MeasurementStatus VARCHAR(20) = 'NotEnabled',
    @MeasurementDetails NVARCHAR(MAX) = NULL,
    @RecordsEvaluated BIGINT = NULL,
    @AffectedRecords BIGINT = NULL,
    @CorrectedRecords BIGINT = NULL,
    @UnresolvedRecords BIGINT = NULL,
    @FailedRecordsBefore BIGINT = NULL,
    @FailedRecordsAfter BIGINT = NULL,
    @ValidationRules NVARCHAR(MAX) = N'[]',
    @MeasurementConfiguration NVARCHAR(MAX) = N'{}'
WITH EXECUTE AS CALLER
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO [logging].[CleansingExecution]
        ([WorkspaceGuid], [PipelineRunGuid], [NotebookGuid], [EntityLayer], [EntityId],
         [RuleOrdinal], [ConfigurationHash], [RuleJson], [FunctionName], [ConfiguredColumns],
         [Parameters], [Status], [DurationMs], [Details], [DomainName], [MeasurementStatus],
         [MeasurementDetails], [RecordsEvaluated], [AffectedRecords], [CorrectedRecords],
         [UnresolvedRecords], [FailedRecordsBefore], [FailedRecordsAfter], [ValidationRules],
         [MeasurementConfiguration])
    VALUES
        (@WorkspaceGuid, @PipelineRunGuid, @NotebookGuid, @EntityLayer, @EntityId,
         @RuleOrdinal, @ConfigurationHash, @RuleJson, @FunctionName, @ConfiguredColumns,
         @Parameters, @Status, @DurationMs, @Details, @DomainName, @MeasurementStatus,
         @MeasurementDetails, @RecordsEvaluated, @AffectedRecords, @CorrectedRecords,
         @UnresolvedRecords, @FailedRecordsBefore, @FailedRecordsAfter, @ValidationRules,
         @MeasurementConfiguration);
END

GO
