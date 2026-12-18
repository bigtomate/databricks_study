#!/usr/bin/env bash
# Deploy the notebooks from the build artifact into the Databricks workspace.
# GitLab equivalent of the course's deploy-notebooks.sh (release step "Deploy Notebooks").
# Needs DATABRICKS_HOST and DATABRICKS_TOKEN (GitLab CI/CD variables).
set -euo pipefail

SOURCE_DIR="${1:-build}"
TARGET_DIR="${DEPLOY_PATH:-/Shared/databricks_study}"

echo "Deploying notebooks from $SOURCE_DIR to $TARGET_DIR"
databricks workspace mkdirs "$TARGET_DIR"
databricks workspace import-dir "$SOURCE_DIR" "$TARGET_DIR" --overwrite
databricks workspace list "$TARGET_DIR"
