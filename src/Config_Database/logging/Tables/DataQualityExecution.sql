CREATE TABLE [logging].[DataQualityExecution] (
    [WorkspaceGuid]       UNIQUEIDENTIFIER NULL,
    [PipelineRunGuid]     UNIQUEIDENTIFIER NULL,
    [NotebookGuid]        UNIQUEIDENTIFIER NULL,
    [SilverLayerEntityId] BIGINT           NULL,
    [DataQualityRuleId]   INT              NULL,
    [RuleName]            NVARCHAR (200)   NULL,
    [RuleType]            NVARCHAR (50)    NULL,
    [Severity]            NVARCHAR (20)    NULL,
    [TotalRows]           BIGINT           NULL,
    [FailedRows]          BIGINT           NULL,
    [Status]              VARCHAR (20)     NULL,
    [Details]             VARCHAR (8000)   NULL,
    [LogDateTime]         DATETIME2 (6)    NULL
);


GO

