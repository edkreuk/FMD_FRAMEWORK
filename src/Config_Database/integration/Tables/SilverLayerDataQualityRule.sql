CREATE TABLE [integration].[SilverLayerDataQualityRule] (
    [DataQualityRuleId]   INT            IDENTITY (1, 1) NOT NULL,
    [SilverLayerEntityId] BIGINT         NOT NULL,
    [RuleName]            NVARCHAR (200) NOT NULL,
    [RuleType]            NVARCHAR (50)  NOT NULL,
    [Columns]             NVARCHAR (1000) NULL,
    [Parameters]          NVARCHAR (MAX) NULL,
    [Severity]            NVARCHAR (20)  DEFAULT ('Warn') NOT NULL,
    [Description]         NVARCHAR (500) NULL,
    [IsActive]            BIT            DEFAULT ((1)) NOT NULL,
    CONSTRAINT [PK_integration_SilverLayerDataQualityRule] PRIMARY KEY CLUSTERED ([DataQualityRuleId] ASC),
    CONSTRAINT [FK_SilverLayerDataQualityRule_SilverLayerEntityId] FOREIGN KEY ([SilverLayerEntityId]) REFERENCES [integration].[SilverLayerEntity] ([SilverLayerEntityId]),
    CONSTRAINT [UC_integration_SilverLayerDataQualityRule] UNIQUE NONCLUSTERED ([SilverLayerEntityId] ASC, [RuleName] ASC),
    CONSTRAINT [CK_SilverLayerDataQualityRule_RuleType] CHECK ([RuleType] IN ('not_null', 'unique', 'range', 'regex', 'accepted_values', 'length', 'custom_expression', 'row_count')),
    CONSTRAINT [CK_SilverLayerDataQualityRule_Severity] CHECK ([Severity] IN ('Warn', 'Quarantine', 'Fail')),
    CONSTRAINT [CK_SilverLayerDataQualityRule_Parameters] CHECK ([Parameters] IS NULL OR ISJSON([Parameters]) = 1)
);


GO

