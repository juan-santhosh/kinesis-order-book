#!/usr/bin/env bash
set -euo pipefail

aws cloudformation package \
  --template-file deploy/template.yaml \
  --s3-bucket "market-data-timemachine-deploy-893445410374-ap-southeast-2-an" \
  --output-template-file deploy/packaged.yaml

aws cloudformation deploy \
  --template-file deploy/packaged.yaml \
  --stack-name timemachine \
  --role-arn "arn:aws:iam::893445410374:role/deploy" \
  --capabilities CAPABILITY_IAM