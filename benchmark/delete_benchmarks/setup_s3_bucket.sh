#!/bin/bash
# Setup script to configure lakeFS with AWS S3 bucket
# Bucket: benchmark-test-lakefs
# Region: us-east-2

set -e

echo "=== Setting up lakeFS with AWS S3 ==="
echo ""

# Check for AWS credentials
if [ -z "$AWS_ACCESS_KEY_ID" ] || [ -z "$AWS_SECRET_ACCESS_KEY" ]; then
    echo "⚠️  AWS credentials not found in environment"
    echo ""
    echo "Please set:"
    echo "  export AWS_ACCESS_KEY_ID='your-access-key'"
    echo "  export AWS_SECRET_ACCESS_KEY='your-secret-key'"
    echo ""
    echo "Or configure AWS CLI:"
    echo "  aws configure"
    echo ""
    read -p "Do you want to continue? (y/n) " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        exit 1
    fi
fi

# S3 Configuration
S3_BUCKET="benchmark-test-lakefs"
S3_REGION="us-east-2"
S3_ENDPOINT=""  # Empty for AWS S3

# Get AWS credentials from environment or AWS CLI
if [ -z "$AWS_ACCESS_KEY_ID" ]; then
    AWS_ACCESS_KEY_ID=$(aws configure get aws_access_key_id 2>/dev/null || echo "")
fi
if [ -z "$AWS_SECRET_ACCESS_KEY" ]; then
    AWS_SECRET_ACCESS_KEY=$(aws configure get aws_secret_access_key 2>/dev/null || echo "")
fi

if [ -z "$AWS_ACCESS_KEY_ID" ] || [ -z "$AWS_SECRET_ACCESS_KEY" ]; then
    echo "❌ Error: AWS credentials not found"
    echo "Please set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
    exit 1
fi

echo "✓ AWS credentials found"
echo "  Access Key: ${AWS_ACCESS_KEY_ID:0:10}..."
echo "  Region: $S3_REGION"
echo "  Bucket: $S3_BUCKET"
echo ""

# Stop existing lakeFS container
echo "Stopping existing lakeFS container..."
docker stop lakefs-benchmark-lakefs 2>/dev/null || true
docker rm lakefs-benchmark-lakefs 2>/dev/null || true

# Start lakeFS with S3 configuration
echo "Starting lakeFS with S3 backend..."
docker run -d \
  --name lakefs-benchmark-lakefs \
  -p 8000:8000 \
  -e LAKEFS_BLOCKSTORE_TYPE=s3 \
  -e LAKEFS_BLOCKSTORE_S3_REGION=$S3_REGION \
  -e LAKEFS_BLOCKSTORE_S3_CREDENTIALS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID \
  -e LAKEFS_BLOCKSTORE_S3_CREDENTIALS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY \
  -e LAKEFS_DATABASE_TYPE=local \
  -e LAKEFS_AUTH_ENCRYPT_SECRET_KEY="some-random-secret-key-change-in-production" \
  -e LAKEFS_INSTALLATION_USER_NAME="admin" \
  -e LAKEFS_INSTALLATION_ACCESS_KEY_ID="$KEY" \
  -e LAKEFS_INSTALLATION_SECRET_ACCESS_KEY="$PASS" \
  treeverse/lakefs:latest run

echo ""
echo "Waiting for lakeFS to start..."
sleep 10

# Check if lakeFS is ready
for i in {1..30}; do
    if curl -s http://localhost:8000/_health > /dev/null 2>&1; then
        echo "✓ lakeFS is ready!"
        break
    fi
    echo "  Waiting... ($i/30)"
    sleep 2
done

# Create repository with S3 namespace
echo ""
echo "Creating repository with S3 storage namespace..."
REPO_NAME="benchmark-s3-repo"
STORAGE_NAMESPACE="s3://${S3_BUCKET}/${REPO_NAME}/"

curl -X POST \
  -u "$KEY:$PASS" \
  -H "Content-Type: application/json" \
  -d "{
    \"name\": \"${REPO_NAME}\",
    \"storage_namespace\": \"${STORAGE_NAMESPACE}\",
    \"default_branch\": \"main\"
  }" \
  "http://localhost:8000/api/v1/repositories" 2>&1 | python3 -m json.tool || echo "Repository may already exist"

echo ""
echo "=== Setup Complete ==="
echo ""
echo "Repository: $REPO_NAME"
echo "Storage Namespace: $STORAGE_NAMESPACE"
echo "S3 Bucket: $S3_BUCKET"
echo ""
echo "To run benchmark:"
echo "  export LAKEFS_ENDPOINT='http://localhost:8000/api/v1'"
echo "  export LAKEFS_ACCESS_KEY='$ACCESS KEY'"
echo "  export LAKEFS_SECRET_KEY='$PASS'"
echo "  export LAKEFS_REPOSITORY='$REPO_NAME'"
echo "  export S3_ACCESS_KEY='$S3ACCESSKEY'"
echo "  export S3_SECRET_KEY='$S3SECRETKEY'"
echo "  export S3_REGION='us-east-2'"
echo ""
echo "  python3 benchmark/delete_benchmarks/run_delete_benchmarks_s3.py \\"
echo "    --scenario-file benchmark/delete_benchmarks/scenarios.minimal.json \\"
echo "    --scenario minimal-test"
echo ""
echo "Or use a scenario from scenarios.s3.json:"
echo "  python3 benchmark/delete_benchmarks/run_delete_benchmarks_s3.py \\"
echo "    --scenario-file benchmark/delete_benchmarks/scenarios.s3.json \\"
echo "    --scenario s3-small-sequential"

