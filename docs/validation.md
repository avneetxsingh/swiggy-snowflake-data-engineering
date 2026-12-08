# Validation

Run `sql/15_validate_project.sql` after the pipeline completes. It only reads tables and streams; selecting a stream does not consume its changes.

## Expected sample results

| Query | Expected result |
|---|---|
| Clean deliveries, orders, order items | 16, 16, 39 |
| Fact rows and calendar dates | 38 and 325 |
| Represented orders and fact subtotal | 16 and INR 18,780 |
| Delivered orders and revenue | 9 and INR 12,210 |
| Duplicate fact IDs | No rows |
| Missing or duplicate current versions | No rows |
| Missing fact dimension references | 0 |
| Pending records in each of the 18 streams | 0 |
| Missing source order | Item 39 references order 17; subtotal INR 134 |
| Menu/restaurant mismatches | 10 |

The final two checks describe known source issues, not successful repairs. The missing-order item remains in the clean layer and is excluded from facts. The menu/restaurant inconsistencies remain as supplied.

## Checks completed during development

- Numbered SQL files `00` through `13` reran without changing final totals.
- Temporary history fixtures tested the first arrival, unchanged business values with different audit timestamps, changed business values and a return to an earlier value. The checks required one current version and a unique key for every stored version.
- Current dimension values and source references were compared with the input CSVs.
- All five reporting views were compared with independent CSV calculations.
- Streamlit's headless AppTest exercised all five available year/month combinations against Snowflake and checked metrics and restaurant results.

The temporary regression fixtures and AppTest harness were development checks, not a committed CI suite. The repeatable SQL audit is included here. A visual browser review of the deployed dashboard remains unverified.

## Interpretation limits

This is a small educational dataset. An empty stream means its currently tracked changes have been processed; it does not prove that every future file is complete or correct. Standard table key declarations are supplemented by explicit validation queries. Dimension dates record warehouse processing time rather than source event-time history.
