#!/bin/bash

# Complete script to create repo and push (if you have repo creation permissions)
# Otherwise, create the repo manually first at https://github.com/new

TOKEN="${GITHUB_TOKEN:-}"
USERNAME="TanmayRanaware"
REPO_NAME="youtube-analytics"

echo "🚀 Setting up YouTube Analytics repository..."

# Try to create repository
echo "Attempting to create repository..."
response=$(curl -X POST \
  -H "Authorization: token ${TOKEN}" \
  -H "Accept: application/vnd.github.v3+json" \
  https://api.github.com/user/repos \
  -d "{\"name\":\"${REPO_NAME}\",\"private\":false,\"description\":\"YouTube User Engagement & Funnel Analytics Platform using Kafka, Spark, and Hive\"}" \
  -s -w "\n%{http_code}")

http_code=$(echo "$response" | tail -1)

if [ "$http_code" = "201" ] || [ "$http_code" = "422" ]; then
  echo "✅ Repository ready (may already exist)"
else
  echo "⚠️  Could not create repository automatically (HTTP $http_code)"
  echo ""
  echo "Please create it manually:"
  echo "1. Go to: https://github.com/new"
  echo "2. Repository name: ${REPO_NAME}"
  echo "3. Description: YouTube User Engagement & Funnel Analytics Platform"
  echo "4. Click 'Create repository'"
  echo ""
  read -p "Press Enter after creating the repository, or Ctrl+C to exit..."
fi

# Set up credentials
echo ""
echo "Setting up Git credentials..."
echo "https://${USERNAME}:${TOKEN}@github.com" > ~/.git-credentials
chmod 600 ~/.git-credentials
git config --global credential.helper store

# Set remote and push
echo "Configuring remote..."
git remote remove origin 2>/dev/null
git remote add origin "https://github.com/${USERNAME}/${REPO_NAME}.git"
git branch -M main

echo "Pushing to GitHub..."
if git push -u origin main 2>&1; then
  echo ""
  echo "✅ Successfully pushed to GitHub!"
  echo "   Repository: https://github.com/${USERNAME}/${REPO_NAME}"
else
  echo ""
  echo "❌ Push failed. Make sure the repository exists on GitHub."
  echo "   Create it at: https://github.com/new?name=${REPO_NAME}"
fi

