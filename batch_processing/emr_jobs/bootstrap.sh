#!/bin/bash
set -e

echo "=== EMR Bootstrap Script ==="
echo "Installing Python dependencies..."

sudo pip3 install --upgrade pip
sudo pip3 install \
    pyarrow==14.0.0 \
    pandas==2.1.0 \
    numpy==1.26.0 \
    great-expectations==0.18.0 \
    boto3==1.34.0 \
    requests==2.31.0

echo "Configuring Spark defaults..."
cat >> /etc/spark/conf/spark-defaults.conf << 'EOF'
spark.sql.parquet.compression.codec snappy
spark.sql.sources.partitionOverwriteMode dynamic
spark.hadoop.fs.s3a.multipart.size 104857600
spark.hadoop.fs.s3a.fast.upload true
spark.hadoop.fs.s3a.fast.upload.buffer disk
EOF

echo "=== Bootstrap complete ==="
