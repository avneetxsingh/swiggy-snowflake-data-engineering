# Dataset setup

Get the sample CSV files from the **Sample CSV Files** section of the [original tutorial](https://data-engineering-simplified.medium.com/swiggy-end-to-end-data-engineering-project-3f1af55005bf). Follow the author's download link and applicable terms.

The downloaded CSVs are not distributed in this repository. The source package did not supply redistribution terms, and some files contain customer contact and address fields.

Create `data/initial/` and `data/delta/`, each with these nine entity folders. Keep the original CSV filenames.

| Downloaded entity | Local folder | Stage prefix |
|---|---|---|
| `01-location-csv` | `location` | `location` |
| `02-restaurant-csv` | `restaurant` | `restaurant` |
| `03-customer-csv` | `customer` | `customer` |
| `04-customer-address-csv` | `customer-address` | `customer_address` |
| `06-menu` | `menu` | `menu` |
| `07-order-csv` | `order` | `orders` |
| `08-order-item-csv` | `order-item` | `order_item` |
| `09-delivery-agent` | `delivery-agent` | `delivery_agent` |
| `10-delivery-csv` | `delivery` | `delivery` |

Files in each source entity's `initial-load` folder go under `data/initial/<entity>/`. Files in its `delta-load` folder go under `data/delta/<entity>/`. Folder names in the download can include numeric prefixes; the local names above are what the scripts expect.

For example, the starting customer file belongs at `data/initial/customer/customers-initial.csv`. Its first delta belongs at `data/delta/customer/day-01-insert-customer.csv`.

Use `order-Item-initial.csv` for the initial order-item load. Keep the larger `order-item-initial-v2.csv` separately under `data/variants/order-item/`; it is not part of the verified sample. Login-audit files are outside this pipeline.

The regular stage layout contains nine initial CSVs and 21 delta CSVs. Some location delta files are deliberate duplicate or invalid-data examples. They can be staged, but the numbered SQL scripts process only the named day 1 and day 2 location files.

Do not load every delta file into one batch. Run each entity's numbered SQL script so its copy and merge steps execute in the documented order.
