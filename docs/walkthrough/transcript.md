# Retail dashboard walkthrough

Version 0.1.0 · Independent synthetic example · English narration

[Release and dashboard download](https://github.com/shivam1-dotcom/walmart-data-engineering/releases/tag/v0.1.0) · [Quick start](https://github.com/shivam1-dotcom/walmart-data-engineering/blob/v0.1.0/docs/quickstart.md)

## 00:00 · November in Seattle

How much did one Seattle store sell through pickup orders in November? Let’s find the answer, then check the numbers against the pipeline.

## 00:09 · Open the offline report

Download the dashboard ZIP from the GitHub release and extract it. Open retail-sales.html in your browser. It works offline.

## 00:18 · Sales and average basket

The Sales tab starts with a full year of synthetic data from twelve stores. Only completed orders count toward revenue. Here, that’s 18,806 baskets. Divide net sales by those baskets and you get $44.10 per order.

## 00:36 · Filter by month, region, store and channel

November is the tallest bar. Hover over it to see the exact amount. Click it to filter the totals. November brought in just under $123,000. Choose West under Region. The store list now shows only that region. Select Seattle, store ten. That leaves 256 completed orders. Now switch the channel to Pickup. Those 46 orders brought in $1,916.28 after discounts. The chart on the right keeps the other channels visible for comparison.

## 01:13 · Verify the CSV export

Click Export CSV to save just the filtered results. The file has one summary row for Seattle pickup, including sales, cost and profit.

## 01:24 · Compare sales with units sold

Reset the filters to bring back the full year and all twelve stores. Scroll down. Electronics leads by sales, with over $176,000. Switch to Units and grocery takes the lead, with more than 43,000 items.

## 01:40 · Read profit and margin

For a different question, open Profitability. How much did the stores keep after merchandise costs? Subtract the cost of goods from net sales and you get about $233,000 in gross profit. That’s a 28.1% gross margin, before operating expenses. Compare the margins below. Electronics earned about 31 cents per sales dollar. Grocery earned about 26.

## 02:08 · Check the saved pipeline run

Open Pipeline to check the saved build behind the report. Spark loads seven source tables into Delta Lake. This first layer is called Bronze. Two snapshots preserve changes to customer and product records. dbt cleans the records in Silver and builds the sales tables in Gold. All 125 data tests passed on this build. See the zeros in the Written column? This repeat run found no new rows to write. The order table explains why only completed baskets contributed to sales. All 80,951 order lines matched across the fact table and the reporting table. These checks describe a saved local run. The report doesn’t monitor live cloud services.

## 02:56 · Use the mobile layout

On a smaller screen the same controls stack vertically. Tap November to get the same result.

## 03:02 · Try another store

Try another store, export your selection, and compare its margin with Seattle’s.

The export demonstration uses one aggregated row for Seattle, WA, store 10 in November 2025. Its 46 pickup orders generated $1,916.28 in net sales and $506.97 in gross profit. No customer records are included. The project is independent of Walmart. AWS and Databricks have not been deployed.

The dashboard footage uses the packaged HTML in an offline Chrome session. The video adds a pointer, focus marks, explanatory titles and captions. Narration was synthesized locally with Kokoro.
