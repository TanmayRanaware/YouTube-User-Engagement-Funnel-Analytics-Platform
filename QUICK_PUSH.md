# Quick Push Instructions

## Step 1: Create Repository on GitHub

Go to: https://github.com/new

- **Repository name**: `youtube-analytics`
- **Description**: YouTube User Engagement & Funnel Analytics Platform
- **Visibility**: Public (or Private)
- **DO NOT** initialize with README (we already have one)

Click "Create repository"

## Step 2: Push to GitHub

Run this command:

```bash
cd /Users/tanmayranaware/Desktop/Projects/youtube-analytics
./push-to-github.sh
```

Or manually:

```bash
git remote add origin https://github.com/TanmayRanaware/youtube-analytics.git
git branch -M main
git push -u origin main
```

## Done! 🎉

Your repository will be at:
https://github.com/TanmayRanaware/youtube-analytics
