# Exercise 28 | Olist to S3 and Athena

Run PowerShell from AI-Powered-Data-Pipeline after extracting cloud28 here. No change to the DAG or Docker images is needed. Wait for the DAG to finish before publishing. Requires Python 3.12 and the original local Exercise 22, 23 and 27 outputs.

## 1. Preview locally
    python -m venv .venv28
    .\.venv28\Scripts\python.exe -m pip install -r .\cloud28\requirements.txt
    .\.venv28\Scripts\python.exe .\cloud28\test_preview.py
    .\.venv28\Scripts\python.exe .\cloud28\publish.py

The tests use synthetic orders and a simulated S3 client. The preview selects the most recently modified verified_*.json and its linked quality and feature reports. It reads the approved item Parquet parts and builds monthly totals in integer Brazilian centavos. Includes every order status present in that snapshot. Freight is separate from merchandise. It excludes individual IDs from the aggregate. The manifest includes run IDs, sizes and SHA-256 checksums. Keep data/, .venv28/ and .env out of Git. Each later command can pin a specific snapshot with --feature-run RUN_ID.

## 2. AWS access and spending
Use your own authorized sandbox. Select Asia Pacific (Mumbai), ap-south-1. In Billing and Cost Management > Budgets, set a small monthly cost budget and actual spend email alerts. Alerts can arrive late and do not cap spending. S3 storage and requests, Glue catalog usage and Athena queries may be charged. Check your plan. No crawler, EC2 or persistent compute is required.

Install or update AWS CLI v2 from https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html and reopen VS Code. Use a limited non-root identity. For browser login use CLI 2.32.0+ with the SignInLocalDevelopmentAccess permission if required by your account. If your existing named profile works, use --profile YOUR_PROFILE instead of olist throughout.

    aws --version
    aws login --profile olist
    aws sts get-caller-identity --profile olist

For IAM Identity Center use these instead of aws login:
    aws configure sso --profile olist
    aws sso login --profile olist
    aws sts get-caller-identity --profile olist

Do not share credentials or commit them to source control. Confirm the intended account locally.

## 3. Private bucket
In the S3 console create a dedicated general purpose bucket with a unique lowercase name using only letters, digits and hyphens. Keep ACLs disabled, all four Block Public Access flags on, default SSE-S3 encryption, and versioning disabled for this disposable lab. Avoid changing any existing buckets.
The supplied s3-uploader-policy.json is for the uploader only. Replace BOTH REPLACE-BUCKET placeholders with the exact bucket name before attaching it to your lab role/user through IAM. Use the account's authorized administrator if needed. This does not grant creation, deletion, login, Athena, or Glue permissions. The publisher checks current account ownership, region and bucket-level public access settings. IAM or organizational policies can still deny requests.

## 4. Publish and verify
    $bucket = 'replace-with-your-real-bucket'
    .\.venv28\Scripts\python.exe .\cloud28\publish.py --bucket $bucket
    .\.venv28\Scripts\python.exe .\cloud28\publish.py --bucket $bucket --upload

Only the last command writes to S3. The default publishes monthly.parquet and manifest.json, under olist28/<feature_id>/summary/. Data files are checksum-verified before the manifest. Repeating identical writes reuses existing matching objects. A conflicting object stops the upload without replacement. A failed run can leave partial files. Check the manifest and successful verification before querying.

Optional only: use --full on BOTH preview and upload to add nine raw files and validated item data to a separate full/ prefix. Confirm you have permission to upload this data. It may include customer identifiers and free-text reviews. The raw files are current local copies, not historical snapshots guaranteed to match the Airflow run. Do not upload logs, secrets, or model files. The lab uses single PUTs intended for these small Olist files.

## 5. Query with Athena
Use the same region and an authorized console identity with Athena workgroup access, Glue database/table creation and metadata access, S3 source read/list access and query results permissions. Lake Formation permissions may also be required. The uploader policy alone is deliberately insufficient.

In Athena create or select a dedicated SQL workgroup. Set the query result location to s3://YOUR-BUCKET/athena-results/ and set a per-query scan limit such as 100 MB. Keep results outside the table prefix. Choose AwsDataCatalog. Open the generated athena.sql in the local directory printed by the publisher. Run one statement at a time in the query editor. The CREATE EXTERNAL TABLE statement registers the Parquet location in the Glue Data Catalog without a crawler. Compare the third statement's five totals with the preview. The last statement displays monthly BRL sales. This does not query the raw files. If the database already exists in another project, use a dedicated database name in the generated SQL.

## 6. Cleanup
If you want to remove the exercise, drop only the external table you created with DROP TABLE olist28.<exact_table_name>; then remove the database if you created it and it is empty. Remove your dedicated Athena workgroup if unused. Separately remove only the lab objects and Athena results in your dedicated bucket, then delete the empty bucket if no longer needed. Remove the lab IAM policy attachment and log out of the named profile. Dropping an external table does not remove S3 data.
