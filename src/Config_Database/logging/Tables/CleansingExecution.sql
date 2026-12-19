CREATE TABLE [logging].[CleansingExecution] (
    [CleansingExecutionId] BIGINT IDENTITY (1, 1) NOT NULL,
    [WorkspaceGuid] UNIQUEIDENTIFIER NULL,
    [PipelineRunGuid] UNIQUEIDENTIFIER NULL,
    [NotebookGuid] UNIQUEIDENTIFIER NULL,
    [EntityLayer] VARCHAR(10) NOT NULL,
    [EntityId] BIGINT NULL,
    [RuleOrdinal] INT NOT NULL,
    [ConfigurationHash] CHAR(64) NOT NULL,
    [RuleJson] NVARCHAR(MAX) NOT NULL,
    [FunctionName] NVARCHAR(200) NULL,
    [ConfiguredColumns] NVARCHAR(MAX) NULL,
    [Parameters] NVARCHAR(MAX) NULL,
    [Status] VARCHAR(20) NOT NULL,
    [DurationMs] BIGINT NOT NULL,
    [Details] NVARCHAR(MAX) NULL,
    [DomainName] NVARCHAR(200) NULL,
    [MeasurementStatus] VARCHAR(20) DEFAULT ('NotEnabled') NOT NULL,
    [MeasurementDetails] NVARCHAR(MAX) NULL,
    [RecordsEvaluated] BIGINT NULL,
    [AffectedRecords] BIGINT NULL,
    [CorrectedRecords] BIGINT NULL,
    [UnresolvedRecords] BIGINT NULL,
    [FailedRecordsBefore] BIGINT NULL,
    [FailedRecordsAfter] BIGINT NULL,
    [ValidationRules] NVARCHAR(MAX) DEFAULT (N'[]') NOT NULL,
    [MeasurementConfiguration] NVARCHAR(MAX) DEFAULT (N'{}') NOT NULL,
    [LogDateTime] DATETIME2(6) DEFAULT (GETDATE()) NOT NULL,
    CONSTRAINT [PK_logging_CleansingExecution] PRIMARY KEY CLUSTERED ([CleansingExecutionId]),
    CONSTRAINT [CK_CleansingExecution_Layer] CHECK ([EntityLayer] IN ('Bronze', 'Silver')),
    CONSTRAINT [CK_CleansingExecution_Status] CHECK ([Status] IN ('Applied', 'Error')),
    CONSTRAINT [CK_CleansingExecution_Duration] CHECK ([DurationMs] >= 0),
    CONSTRAINT [CK_CleansingExecution_Ordinal] CHECK ([RuleOrdinal] >= 0),
    CONSTRAINT [CK_CleansingExecution_RuleJson] CHECK (ISJSON(CONCAT(N'[', [RuleJson], N']')) = 1),
    CONSTRAINT [CK_CleansingExecution_MeasurementStatus] CHECK ([MeasurementStatus] IN ('NotEnabled', 'Measured', 'Unsupported', 'Error')),
    CONSTRAINT [CK_CleansingExecution_RecordCounts] CHECK (
        ([RecordsEvaluated] IS NULL OR [RecordsEvaluated] >= 0)
        AND ([AffectedRecords] IS NULL OR [AffectedRecords] >= 0)
        AND ([CorrectedRecords] IS NULL OR [CorrectedRecords] >= 0)
        AND ([UnresolvedRecords] IS NULL OR [UnresolvedRecords] >= 0)
        AND ([FailedRecordsBefore] IS NULL OR [FailedRecordsBefore] >= 0)
        AND ([FailedRecordsAfter] IS NULL OR [FailedRecordsAfter] >= 0)),
    CONSTRAINT [CK_CleansingExecution_ValidationRules] CHECK (ISJSON([ValidationRules]) = 1),
    CONSTRAINT [CK_CleansingExecution_MeasurementConfiguration] CHECK (ISJSON([MeasurementConfiguration]) = 1)
);

GO
