#!/bin/bash
# Runs inside LocalStack once it is ready: creates the S3 bucket and SNS topic Sentinel uses.
set -euo pipefail
awslocal s3 mb s3://sentinel-reports || true
awslocal sns create-topic --name sentinel-alerts || true
echo "LocalStack resources ready"
