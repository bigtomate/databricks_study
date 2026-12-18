#!/usr/bin/env bash
# Run 08-batch-test as a one-time serverless job and fail the pipeline if the test fails.
# GitLab equivalent of the course's run-integration-test.sh (release step "Run Integration Test").
# Needs DATABRICKS_HOST and DATABRICKS_TOKEN (GitLab CI/CD variables).
set -euo pipefail

TARGET_DIR="${DEPLOY_PATH:-/Shared/databricks_study}"
ENVIRONMENT="${TEST_ENVIRONMENT:-dev}"

cat > run.json <<EOF
{
  "run_name": "TestRun-${CI_PIPELINE_ID:-local}",
  "tasks": [
    {
      "task_key": "BatchTest",
      "notebook_task": {
        "notebook_path": "${TARGET_DIR}/08-batch-test",
        "base_parameters": {"Environment": "${ENVIRONMENT}"},
        "source": "WORKSPACE"
      },
      "timeout_seconds": 3600
    }
  ]
}
EOF

echo "Running ${TARGET_DIR}/08-batch-test with Environment=${ENVIRONMENT} (serverless)..."
# Waits until the run has finished
databricks jobs submit --json @run.json --timeout 70m --output json > result.json

python3 - <<'PY'
import json, subprocess, sys
run = json.load(open("result.json"))
state = run.get("state", {})
result = state.get("result_state")
print(f"Run {run.get('run_id')}: {result} - {state.get('state_message', '')}")
print(f"Run page: {run.get('run_page_url')}")
if result != "SUCCESS":
    # Show the notebook's error message in the GitLab log
    for task in run.get("tasks", []):
        out = subprocess.run(["databricks", "jobs", "get-run-output", str(task["run_id"]), "--output", "json"],
                             capture_output=True, text=True)
        if out.returncode == 0:
            o = json.loads(out.stdout)
            print(f"\nTask {task['task_key']} error:\n{o.get('error', '')}\n{o.get('error_trace', '')[-3000:]}")
    sys.exit(1)
PY
