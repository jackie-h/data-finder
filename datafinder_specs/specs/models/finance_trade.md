# Finance Trade Model

## Sub-Domain: finance.trade

### Class: Trade

| Name  | Description                    |
|-------|--------------------------------|
| Trade | A trade executed on an account |

| Property   | Id         | Type       | Multiplicity | Key | Description                           |
|------------|------------|------------|--------------|-----|---------------------------------------|
| Symbol     | symbol     | String     | 1            | Y   | The symbol of the instrument traded   |
| Price      | price      | Double     | 1            |     | The price at which trade was executed |
| Is Settled | isSettled  | Boolean    | 1            |     |                                       |

### Class: ContractualPosition

| Name               | Description                                             |
|--------------------|---------------------------------------------------------|
| ContractualPosition | A position on a given business date as of a processing time |

| Property      | Id            | Type     | Multiplicity | Key | Description              |
|---------------|---------------|----------|--------------|-----|--------------------------|
| Quantity      | quantity      | Double   | 1            |     | Net quantity of position |
| Npv           | npv           | Double   | 1            |     | Net present value        |

### Class: FinancialMeasure

| Name             | Description                                                                                  |
|------------------|----------------------------------------------------------------------------------------------|
| FinancialMeasure | A measure of an account, such as its realized profit and loss, on a business date as of a processing time |

| Property      | Id           | Type    | Multiplicity | Key | Description                                                     |
|---------------|--------------|---------|--------------|-----|-----------------------------------------------------------------|
| Measure Type  | measureType  | String  | 1            |     | What is measured, such as Realized Profit and Loss              |
| Measure Value | measureValue | Decimal | 1            |     | The value of the measure, in the currency of the account        |

### Association: TradeAccount

| Name         | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                  |
|--------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|------------------------------|
| TradeAccount | Trade  | Account              | account            | 1                   | Account | Trades               | trades             | *                   | Links a trade to its account |

### Association: TradeInstrument

| Name            | Source | Source Property Name | Source Property ID | Source Multiplicity | Target     | Target Property Name | Target Property ID | Target Multiplicity | Description           |
|-----------------|--------|----------------------|--------------------|---------------------|------------|----------------------|--------------------|---------------------|-----------------------|
| TradeInstrument | Trade  | Instrument           | instrument         | 0..1                | Instrument |                      |                    | *                   | The instrument traded |

### Association: PositionAccount

| Name            | Source              | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                    |
|-----------------|---------------------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|--------------------------------|
| PositionAccount | ContractualPosition | Account              | account            | 1                   | Account | Positions            | positions          | *                   | Links a position to its account |

### Association: MeasureAccount

| Name           | Source           | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                         |
|----------------|------------------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------------------------------|
| MeasureAccount | FinancialMeasure | Account              | account            | 1                   | Account | Measures             | measures           | *                   | Links a measure to its account      |
