CREATE TABLE [lab].[Sales] (
    [SaleID]     INT                                                                      NULL,
    [Department] VARCHAR (20)                                                             NULL,
    [Customer]   VARCHAR (50)                                                             NULL,
    [Amount]     DECIMAL (10, 2)                                                          NULL,
    [CardNumber] VARCHAR (19) MASKED WITH (FUNCTION = 'partial(0, "XXXX-XXXX-XXXX-", 4)') NULL
);


GO