#!/bin/bash

# Fix deployment script for Ubuntu environment
# Removes non-existent database service files that cause build errors

echo "🔧 Fixing deployment for Ubuntu environment..."

# Navigate to project root
cd "$(dirname "$0")"

echo "📁 Current directory: $(pwd)"

# Remove database service files that reference non-existent tables
echo "🗑️  Removing non-existent database service files..."

if [ -f "src/services/database/outcomes.ts" ]; then
    echo "  - Removing src/services/database/outcomes.ts"
    rm -f src/services/database/outcomes.ts
else
    echo "  - src/services/database/outcomes.ts not found (already removed)"
fi

if [ -f "src/services/database/semantic-groups.ts" ]; then
    echo "  - Removing src/services/database/semantic-groups.ts"
    rm -f src/services/database/semantic-groups.ts
else
    echo "  - src/services/database/semantic-groups.ts not found (already removed)"
fi

# List remaining database service files
echo ""
echo "📋 Remaining database service files:"
ls -la src/services/database/

# Run build to verify fix
echo ""
echo "🏗️  Running build test..."
if pnpm run build; then
    echo "✅ Build successful! Deployment fixed."
else
    echo "❌ Build failed. Check for remaining issues."
    exit 1
fi

echo ""
echo "🎉 Deployment fix complete!"