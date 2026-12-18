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
    [LogDateTime] DATETIME2(6) DEFAULT (GETDATE()) NOT NULL,
    CONSTRAINT [PK_logging_CleansingExecution] PRIMARY KEY CLUSTERED ([CleansingExecutionId]),
    CONSTRAINT [CK_CleansingExecution_Layer] CHECK ([EntityLayer] IN ('Bronze', 'Silver')),
    CONSTRAINT [CK_CleansingExecution_Status] CHECK ([Status] IN ('Applied', 'Error')),
    CONSTRAINT [CK_CleansingExecution_Duration] CHECK ([DurationMs] >= 0),
    CONSTRAINT [CK_CleansingExecution_Ordinal] CHECK ([RuleOrdinal] >= 0),
    CONSTRAINT [CK_CleansingExecution_RuleJson] CHECK (ISJSON(CONCAT(N'[', [RuleJson], N']')) = 1)
);

GO
