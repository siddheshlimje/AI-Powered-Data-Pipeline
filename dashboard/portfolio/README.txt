EXERCISE 29-D
Open Olist.pbip from this extracted folder, refresh and save a separate PBIX.
The new Evaluation query reads only local report metadata via Folder.Files under your data folder. It needs Exercise 27 verified_*.json under orchestration and the matching machine_learning/model_runs/<ID>/model_report.json.
Newest means latest feature run ID. Model cards use the final test period. Candidate comparison uses the validation period. All On Time is the accuracy of always forecasting on-time delivery. The confusion table shows one test run. Review Flags shows the anomaly run ID and count for each verified feature run, sorted by flag count. The flagged orders card refers to the newest run.
Check TP+FP+FN+TN = Test Orders. Recall = TP/(TP+FN) where defined. Passing the workflow does not authorize model deployment.
The earlier pages use the distributed templates and exclude your own local edits.

EXERCISE 29-C  /  DELIVERY & LOGISTICS
Extract into a new folder. Open Olist.pbip > Home > Refresh. Save a new PBIX.
Delivery uses olist_orders_dataset.csv and olist_customers_dataset.csv from the raw Olist folder. Destination is customer state. One row per order, including orders without items. Dates are calendar dates. Avg Days is purchase to receipt among scored orders. Avg Delay is days past the estimate among late orders. Check that All Orders equals the sum of outcome counts. The unfiltered reference is 99,441 orders.
The first two pages retain the 29-B Fixed definitions. Local changes on your machine are separate.

REFRESH FIX
Open Olist.pbip from this new folder and refresh. ItemSales uses a single Folder.Contents source. Keep the five CSVs in the same raw folder. Keep the existing privacy settings.

OLIST  /  EXERCISE 29-B
Extract this entire ZIP into a new folder. Keep both project directories beside Olist.pbip.
Double-click Olist.pbip, select Home > Refresh and select Products & Sellers.
Save a new copy as Olist_Analytics.pbix by selecting the Power BI Desktop (*.pbix) file type.
Keep your existing report. Page 1 uses the supplied 29-A design and does not include edits made on your PC.

LOCAL SOURCES
The project expects C:\AI-Powered-Data-Pipeline
Executive Overview reads dashboard\data\monthly_sales.csv.
Products & Sellers reads data\raw\olist with these five original files:
olist_order_items_dataset.csv
olist_products_dataset.csv
product_category_name_translation.csv
olist_sellers_dataset.csv
olist_orders_dataset.csv
If moved, change the folder or file path in Transform Data > select query > Advanced Editor. Apply and refresh.
If prompted for privacy, use the same appropriate privacy level for these local files.
No AWS, Docker, Python or new database connection is required.

HOW TO READ THE PAGE
Choose a seller state, a category and a purchase month range. The top ten in each group are recalculated for the selection. Ties are resolved alphabetically. Each page filters separately.
Active sellers and products sold count distinct IDs on purchased items. Units Sold counts item lines. All statuses are included. These are gross merchandise amounts excluding freight, not net revenue.
Seller labels are state codes plus shortened IDs. Refresh checks them for collisions and checks the uniqueness of order and item number together. Missing translations use Portuguese, then Uncategorized.
The state chart counts sellers by seller location, not destination.
The table shows category sales as a share of the selection and freight divided by category merchandise sales. Click its headers to sort.
For seller performance select a seller bar to inspect the related categories and freight. Clear selections by clicking blank space and clear slicers using the eraser.

CHECK BEFORE PRESENTING
Compare both pages with no filters. The 29-A screenshot showed 112,650 items, R$13,591,643.70 merchandise and R$2,251,909.54 freight. These are comparison figures, not embedded data. If totals differ, check source versions and quality exclusions before drawing conclusions. Page 2 uses the raw CSVs while page 1 uses the processed summary.
Before sharing source files publicly, replace personal Windows paths and exclude .pbi caches.
