{% docs __overview__ %}
# AdventureWorks data catalogue

Look up what each table and column of the warehouse means, and which tables it is built from.

| Layer | What it holds | In the menu on the left |
|---|---|---|
| Bronze | Raw copies of the SQL Server tables | Sources > bronze |
| History | Older versions of the Bronze rows | Projects > adventureworks_analytics > snapshots |
| Silver | Cleaned tables with clear column names | Projects > adventureworks_analytics > models > silver |
| Gold | Tables for reports; Power BI reads these | Projects > adventureworks_analytics > models > gold |

**Find a table or column:** type its name in the search box at the top. On a table's page, click a column to read its full description.

**See where data comes from and goes to:** open a table, then click the round green button at the bottom right. The small graph shows the direct neighbours. Click its top right corner to see the whole path, from Bronze on the left to Gold on the right.

**Good places to start:** `fact_sales` (revenue), `customer_rfm` (customer groups), `customer_cohort` (customers who come back), `fact_purchasing` (vendors), `fact_inventory` (stock), `fact_production` (work orders).

This page is built from the code only, without a database connection, so it shows no data types and no row counts. Gold tables show the schema `gold_a`: `gold_a` and `gold_b` take turns, and reports read the one in use through the views in `gold`.

[Back to the architecture diagram](../)
{% enddocs %}

{% docs history_table %}
Every version of each row of the Bronze table with the same name. A new version is stored when the row changes; `dbt_valid_from` and `dbt_valid_to` say when a version was current. Versions replaced more than 90 days ago are deleted.
{% enddocs %}

{% docs _source_system %}
Technical: name of the system the row was read from.
{% enddocs %}

{% docs _load_date %}
Technical: when the row was loaded into Bronze.
{% enddocs %}

{% docs _record_hash %}
Technical: fingerprint of the source row. It changes when any source column changes.
{% enddocs %}

{% docs source_snapshot_id %}
Technical: id of the Bronze load this row was built from. All tables of one run have the same id.
{% enddocs %}

{% docs created_at %}
Technical: when this Gold table was built.
{% enddocs %}

{% docs gold_version %}
Technical: number of the Gold build, for example v025. It goes up by one with each build.
{% enddocs %}
