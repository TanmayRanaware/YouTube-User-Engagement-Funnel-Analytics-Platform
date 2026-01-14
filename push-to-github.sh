#!/bin/bash

# Script to push youtube-analytics to GitHub
# Make sure the repository exists on GitHub first: https://github.com/new

TOKEN="${GITHUB_TOKEN:-}"
USERNAME="TanmayRanaware"
REPO_NAME="youtube-analytics"

echo "🚀 Pushing youtube-analytics to GitHub..."

# Set up credentials
echo "https://${USERNAME}:${TOKEN}@github.com" > ~/.git-credentials
chmod 600 ~/.git-credentials
git config --global credential.helper store

# Set remote and push
git remote set-url origin "https://github.com/${USERNAME}/${REPO_NAME}.git"
git branch -M main

echo "Pushing to GitHub..."
if git push -u origin main 2>&1 | grep -q "Repository not found"; then
    echo "❌ Repository not found. Please create it first:"
    echo "   https://github.com/new?name=${REPO_NAME}"
    echo ""
    echo "Then run this script again."
else
    echo "✅ Successfully pushed to GitHub!"
    echo "   https://github.com/${USERNAME}/${REPO_NAME}"
fi

