#!/usr/bin/env bash
# Usage: bash scripts/test_api.sh IMAGE_PATH MOVEMENT_ID
# List IDs: bash scripts/test_api.sh --list
# Resume: bash scripts/test_api.sh --job-id VIDEO_JOB_ID
set -euo pipefail

project_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
api_key=${LTX_API_KEY:-$(sed -n 's/^LTX_API_KEY=//p' "$project_dir/.env" | head -n 1)}
api_url=${LTX_API_URL:-http://127.0.0.1:8000}
if [[ -z $api_key ]]; then echo 'Set LTX_API_KEY in .env or your shell' >&2; exit 1; fi

if [[ ${1:-} == --list ]]; then
  curl -fsS "$api_url/v1/movements" -H "Authorization: Bearer $api_key" |
    jq -r '.[] | "\(.id)\t\(.name)"'
  exit
elif [[ ${1:-} == --job-id ]]; then
  job_id=${2:?Provide the video job ID}
else
  image=${1:?Provide an image path}
  movement_id=${2:?Provide a movement ID; see --list}
  [[ -f $image ]] || { echo "Image not found: $image" >&2; exit 1; }
  response=$(curl -fsS -X POST "$api_url/v1/videos" \
    -H "Authorization: Bearer $api_key" \
    -F "image=@$image" --form-string "movement_id=$movement_id")
  job_id=$(jq -er '.id' <<<"$response")
  echo "Submitted job: $job_id"
fi

while true; do
  response=$(curl -fsS "$api_url/v1/videos/$job_id" \
    -H "Authorization: Bearer $api_key")
  status=$(jq -r '.status' <<<"$response")
  echo "Status: $status"
  [[ $status == completed ]] && break
  if [[ $status == failed ]]; then jq -r '.error' <<<"$response" >&2; exit 1; fi
  sleep 10
done

mkdir -p "$project_dir/outputs"
output="$project_dir/outputs/$job_id.mp4"
curl -fsS "$api_url/v1/videos/$job_id/download" \
  -H "Authorization: Bearer $api_key" -o "$output"
echo "Saved: $output"
