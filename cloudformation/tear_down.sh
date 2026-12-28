#!/usr/bin/env bash
set -euo pipefail

aws cloudformation deploy \
  --template-file cloudformation/packaged.yaml \
  --stack-name timemachine \
  --role-arn "arn:aws:iam::893445410374:role/deploy" \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides Streaming=off