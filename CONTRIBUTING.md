# Contributing

Keep changes focused on the food-delivery pipeline described in the README. Explain the problem, expected behavior and validation in a pull request.

- Use the numbered file order and existing Snowflake object names.
- Preserve source records; report data-quality issues instead of inventing missing data.
- Check that merges keep one current dimension version per business key and one fact row per order item.
- Run `sql/15_validate_project.sql` in your own account after SQL changes. Include relevant results without customer details or connection information.
- For dashboard changes, check both years and the available month filters. Verify the displayed metrics against the reporting views.

Do not commit downloaded CSVs, connection profiles, credentials or `dashboard/output/`. Attribute any third-party material and retain its original licensing information.
