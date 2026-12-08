# Swiggy Snowflake Data Engineering

An end-to-end food-delivery analytics project using Snowflake SQL, streams, `MERGE`, SCD Type 2 dimensions and Streamlit. Built by [Avneet Singh](https://github.com/avneetxsingh) while learning how to move from loading CSV files to maintaining a warehouse that can handle later changes.

**Verified sample:** 38 fact rows | 16 represented orders | INR 12,210 delivered revenue | 18 streams with no pending changes.

## Problem statement

Food-delivery reporting needs information from orders, item lines, restaurants, customers, addresses, menus and deliveries. Loading these files into one table does not solve the harder problems: records arrive in batches, existing details change, joins can duplicate order items, and incomplete source records can distort reported totals.

This project builds a three-layer Snowflake warehouse to preserve raw inputs, maintain clean records, retain dimension history and produce consistent revenue metrics. It uses the small CSV dataset supplied with the tutorial; the results demonstrate the pipeline, not Swiggy's actual business performance.

## Architecture

```mermaid
flowchart LR
    A[Initial and delta CSV files] -->|Snowflake CLI upload| B[Internal stage]
    B -->|COPY INTO| C[STAGE_SCH<br/>Raw tables and append-only streams]
    C -->|MERGE| D[CLEAN_SCH<br/>Typed records and change streams]
    D --> E[CONSUMPTION_SCH<br/>Six SCD Type 2 dimensions]
    D --> F[Order-item fact]
    E --> F
    G[Generated date dimension] --> F
    F --> H[Five reporting views]
    H --> I[Streamlit revenue dashboard]
```

| Layer | Responsibility |
|---|---|
| Stage | Preserve source values and file metadata; capture inserted rows. |
| Clean | Convert data types and merge the latest business details by source ID. |
| Consumption | Preserve dimension versions and join transactions into an order-item fact table. |

The **fact grain is one row per order item**. An order with three item lines produces three fact rows and counts as one distinct order. Revenue views aggregate line subtotals; largest order value is calculated after summing each order's lines.

## What I implemented

- Nine source entities loaded through an internal stage and `COPY INTO`.
- Initial, day 1 and day 2 batches processed in order.
- Six SCD Type 2 dimensions with effective dates, current flags and version keys.
- A 325-day date dimension generated from the order-date range.
- An incremental fact merge driven by changes to orders, deliveries or order items.
- Five revenue views and a dashboard with year/month filters, KPIs, trends and restaurant results.
- SQL checks for duplicate IDs, current versions, missing references and source inconsistencies.

## Repository guide

```text
sql/          Snowflake setup, pipelines, reporting and validation
dashboard/   Streamlit app and deployment configuration
data/        Dataset setup guide; downloaded CSVs stay local
docs/        Validation notes
```

| Files | Purpose |
|---|---|
| `sql/00_environment_setup.sql` | Database, schemas, file format, stage and governance objects. |
| `01_upload_files.ps1`, `sql/01_check_uploaded_files.sql` | Upload files and inspect the stage. |
| `sql/02` to `sql/07` | Location, restaurant, customer, address, menu and delivery-agent dimensions. |
| `sql/08_delivery.sql`, `sql/09_orders.sql`, `sql/10_order_items.sql` | Transaction ingestion and clean merges. |
| `sql/11_date_dimension.sql` | Calendar generation. |
| `sql/12_order_item_fact.sql` | Fact loading and source-quality checks. |
| `sql/13_reporting_views.sql` | Revenue aggregations. |
| `14_streamlit_dashboard.ps1`, `dashboard/` | Dashboard source and deployment. |
| `sql/15_validate_project.sql` | Read-only validation queries. |

## Run it

You need Snowflake, Snowflake CLI and PowerShell. The scripts use `SYSADMIN`, database `SWIGGY_DB` and an existing warehouse named `COMPUTE_WH`. The tag and masking-policy statements require Enterprise Edition or higher. Creating a policy does not attach it to a column.

1. Clone this repository and obtain the tutorial's CSV files using the [dataset guide](data/README.md).
2. Configure a CLI connection named `swiggy` with your own account, user and authentication method. Keep credentials outside the repository.
3. Run `sql/00_environment_setup.sql` in your Snowflake SQL editor.
4. Upload the files from the repository root:

   ```powershell
   .\01_upload_files.ps1
   ```

5. Run `sql/01_check_uploaded_files.sql`, then SQL files `02` through `13` in the `sql/` folder in numeric order. Keep autocommit enabled so downstream streams can see each completed stage.
6. Run `sql/15_validate_project.sql` and compare the results with [the validation notes](docs/validation.md).
7. Deploy the dashboard:

   ```powershell
   .\14_streamlit_dashboard.ps1
   ```

The deployment command prints the app URL for your account. The app runs inside Snowflake and requires account access; this repository is the public portfolio artifact.

These are manual batch scripts. No Snowpipe, scheduled tasks or external orchestration is configured. Normal COPY history and `IF NOT EXISTS` preserve loaded data on a repeat run; the scripts do not force reloads or recreate streams.

## Results and validation

| Check | Sample result |
|---|---:|
| Clean deliveries / orders / order items | 16 / 16 / 39 |
| Fact rows / represented orders | 38 / 16 |
| Calendar dates | 325 |
| Fact subtotal, all delivery statuses | INR 18,780 |
| Delivered revenue / delivered orders | INR 12,210 / 9 |

SQL files `00` through `13` were rerun successfully without changing the final totals. History regression checks covered an initial arrival, an audit-only arrival, a business change and a return to the original value. Headless Streamlit tests passed all five available year/month combinations against Snowflake. A visual browser review has not been verified.

## Challenges and lessons learned

- **History depends on meaningful changes.** Updating an unchanged business record can generate unnecessary change events. Clean merges compare business attributes before updating.
- **Joins must preserve grain.** Facts use current dimension versions and the delivery's actual address rather than joining an order to every address a customer owns.
- **Related records can arrive separately.** Transaction streams identify affected orders; the fact query then joins the full clean tables instead of requiring all related rows in the same stream batch.
- **Source problems should stay visible.** Item 39 references missing order 17, so its INR 134 remains in the clean layer and is excluded from the fact. Ten lines also have menu/restaurant mismatches; their supplied values are preserved and reported.

Dimension validity dates represent warehouse processing time. This project does not reconstruct which source version was valid on a historical order date, and the sample's data-quality issues limit business interpretation.

## Attribution and licensing

Based on [Data Engineering Simplified's Swiggy end-to-end project](https://data-engineering-simplified.medium.com/swiggy-end-to-end-data-engineering-project-3f1af55005bf). The implementation is adapted for this account and dataset, with changes to batch execution, history matching, fact joins and order-level calculations.

Original contributions are covered by [LICENSE](LICENSE). Third-party tutorial material and datasets retain their own rights; see [NOTICE.md](NOTICE.md). CSV files are excluded because redistribution terms were not supplied. This is an independent educational project with no affiliation with Swiggy.
