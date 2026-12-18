CREATE VIEW [reporting].[vw_CleansingExecution]
AS
SELECT
    [Execution Id] = E.[CleansingExecutionId],
    [Entity Key] = CAST(CONCAT(E.[EntityLayer], ':', COALESCE(CAST(E.[EntityId] AS VARCHAR(20)), 'Unknown')) AS VARCHAR(40)),
    [Rule Key] = CAST(CONCAT(E.[EntityLayer], ':', COALESCE(CAST(E.[EntityId] AS VARCHAR(20)), 'Unknown'),
                            ':', E.[RuleOrdinal], ':', E.[ConfigurationHash]) AS VARCHAR(120)),
    [Application Date] = CAST(E.[LogDateTime] AS DATE),
    [Application Time] = E.[LogDateTime],
    [Rule Ordinal] = E.[RuleOrdinal],
    [Configured Columns] = E.[ConfiguredColumns],
    [Parameters] = E.[Parameters],
    [Status] = CAST(CASE WHEN E.[Status] = 'Applied' AND
                             (E.[RuleOrdinal] = 0 OR NULLIF(LTRIM(RTRIM(E.[FunctionName])), '') IS NULL)
                        THEN 'Unknown' ELSE E.[Status] END AS VARCHAR(20)),
    [Duration (ms)] = E.[DurationMs],
    [Pipeline Run] = CAST(E.[PipelineRunGuid] AS VARCHAR(36)),
    [Notebook Run] = CAST(E.[NotebookGuid] AS VARCHAR(36)),
    [Workspace Guid] = CAST(E.[WorkspaceGuid] AS VARCHAR(36)),
    [Details] = E.[Details]
FROM [logging].[CleansingExecution] E

GO
