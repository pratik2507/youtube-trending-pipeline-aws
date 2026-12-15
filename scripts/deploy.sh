#!/usr/bin/env bash
# Deploy the stack, then upload the Glue code and (if present) the Kaggle history.
# Usage: scripts/deploy.sh you@example.com
set -euo pipefail
cd "$(dirname "$0")/.."
EMAIL="${1:?Usage: scripts/deploy.sh <alert-email>}"
STACK=youtube-trending-pipeline

sam build --template infra/template.yaml
sam deploy --stack-name "$STACK" --resolve-s3 --capabilities CAPABILITY_IAM --parameter-overrides "AlertEmail=$EMAIL"
BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK" --query "Stacks[0].Outputs[?OutputKey=='LakeBucket'].OutputValue" --output text)

(cd src && zip -qr ../pipeline.zip pipeline -x '*__pycache__*')
aws s3 cp pipeline.zip "s3://$BUCKET/code/pipeline.zip" && rm pipeline.zip
aws s3 cp glue/ "s3://$BUCKET/code/" --recursive --exclude '*' --include '*.py'

for R in IN US GB CA; do
  if [ -f "data/kaggle/${R}videos.csv" ]; then
    aws s3 cp "data/kaggle/${R}videos.csv" "s3://$BUCKET/bronze/videos/source=kaggle/region=$R/${R}videos.csv"
  fi
done
echo "Lake: s3://$BUCKET"
