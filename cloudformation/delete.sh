#!/usr/bin/env bash
set -euo pipefail

aws cloudformation delete-stack --stack-name timemachine
aws cloudformation wait stack-delete-complete --stack-name timemachine