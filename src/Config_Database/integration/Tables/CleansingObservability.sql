CREATE TABLE [integration].[CleansingObservability] (
    [CleansingObservabilityId] BIGINT         IDENTITY (1, 1) NOT NULL,
    [EntityLayer]               VARCHAR (10)   NOT NULL,
    [EntityId]                  BIGINT         NOT NULL,
    [Enabled]                   BIT            DEFAULT ((0)) NOT NULL,
    [DomainName]                NVARCHAR (200) NOT NULL,
    [ValidationRules]           NVARCHAR (MAX) DEFAULT (N'[]') NOT NULL,
    [UpdatedAt]                 DATETIME2 (6)  DEFAULT (GETUTCDATE()) NOT NULL,
    CONSTRAINT [PK_integration_CleansingObservability] PRIMARY KEY CLUSTERED ([CleansingObservabilityId]),
    CONSTRAINT [UC_integration_CleansingObservability] UNIQUE NONCLUSTERED ([EntityLayer], [EntityId]),
    CONSTRAINT [CK_CleansingObservability_Layer] CHECK ([EntityLayer] IN ('Bronze', 'Silver')),
    CONSTRAINT [CK_CleansingObservability_ValidationRules] CHECK (ISJSON([ValidationRules]) = 1)
);

GO
