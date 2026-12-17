# Stage only the shared Glue code. Preserve both Bronze batches and the old release.
param([string]$ProfileName = "my-aws-project")
$ErrorActionPreference = "Stop"
$awsArgs = @("--profile", $ProfileName, "--region", "ap-southeast-2", "--no-cli-pager")
$identity = aws sts get-caller-identity @awsArgs --output json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or !$identity.Account -or $identity.Arn -match ':root$') { throw "Check AWS identity" }
$bucket = aws cloudformation describe-stacks --stack-name chronosledger-dev-storage @awsArgs --query "Stacks[0].Outputs[?OutputKey=='DataBucketName'].OutputValue | [0]" --output text
if ($LASTEXITCODE -ne 0 -or $bucket -notlike "chronosledger-dev-storage-databucket-*") { throw "Unexpected storage stack" }
foreach ($file in "src/schemas.py", "glue/silver.py", "glue/gold.py") {
    $key = "scripts/pipeline-v2/" + (Split-Path -Leaf $file)
    # A retry can reuse identical files but must never overwrite different content.
    $match = aws s3api list-objects-v2 --bucket $bucket --expected-bucket-owner $identity.Account --prefix $key @awsArgs --output json | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) { throw "Unable to inspect $key" }
    $existing = $match.Contents | Where-Object Key -ceq $key
    if ($existing) {
        if ($existing.ETag.Trim('"') -ne (Get-FileHash $file -Algorithm MD5).Hash) { throw "Review existing $key" }
        Write-Host "Already staged $key"
        continue
    }
    aws s3api put-object --bucket $bucket --expected-bucket-owner $identity.Account --key $key --body $file --if-none-match "*" @awsArgs
    if ($LASTEXITCODE -ne 0) { throw "Stopped at $key" }
}
