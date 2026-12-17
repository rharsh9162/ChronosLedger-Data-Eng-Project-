# Run from the repository root. Upload scripts first and the Bronze manifest last.
param([string]$ProfileName = "my-aws-project")
$ErrorActionPreference = "Stop"
$cfg = Get-Content -LiteralPath output/batch2-input.json -Raw | ConvertFrom-Json
$python = ".\.venv\Scripts\python.exe"
$region = "ap-southeast-2"
$bucket = aws cloudformation describe-stacks --stack-name chronosledger-dev-storage --region $region --profile $ProfileName --query "Stacks[0].Outputs[?OutputKey=='DataBucketName'].OutputValue | [0]" --output text
if ($LASTEXITCODE -ne 0 -or $bucket -cne $cfg.DataBucketName) { throw "Unexpected storage stack" }

# Reuse the validated uploader for the four data objects. Never replace a key.
& $python -m scripts.upload_batches preview --run $cfg.RunId --batch batch2
if ($LASTEXITCODE -ne 0) { throw "Local manifest check failed" }
foreach ($file in "src/schemas.py", "glue/batch1_silver.py", "glue/batch1_gold.py", "glue/batch2.py") {
    $key = "scripts/batch2/" + (Split-Path -Leaf $file)
    aws s3api put-object --bucket $bucket --key $key --body $file --if-none-match "*" --profile $ProfileName --region $region --no-cli-pager
    if ($LASTEXITCODE -ne 0) { throw "Stopped at $key. Inspect existing objects before retrying." }
}
& $python -m scripts.upload_batches upload --run $cfg.RunId --batch batch2 --profile $ProfileName
if ($LASTEXITCODE -ne 0) { throw "Incomplete Batch 2 upload. Inspect existing objects before retrying." }
