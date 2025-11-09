#!/bin/bash

# Unified start script for demo-app
# Handles setup and running with hot reload support
# Usage: ./start.sh [dev|prod]  (defaults to prod)

set -e

# Get mode from command line argument or default to prod
MODE=${1:-prod}

# Validate mode
if [ "$MODE" != "dev" ] && [ "$MODE" != "prod" ]; then
    echo "❌ Error: Invalid mode '$MODE'"
    echo "   Usage: ./start.sh [dev|prod]"
    echo "   Example: ./start.sh dev   (editable install + hot reload)"
    echo "   Example: ./start.sh prod  (PyPI install, no reload)"
    exit 1
fi

ENV=$MODE
export ENV=$MODE

echo "🚀 Laakhay Data Visualization Demo App"
echo "   Mode: $MODE"
echo ""

# Setup dependencies if needed
if [ "$MODE" = "dev" ]; then
    echo "📦 Development mode detected"
    echo "   Installing laakhay-data in editable mode from ../data"
    echo "   Hot reload enabled for both app.py and ../data changes"
    echo ""
    
    # Install dependencies from PyPI first
    uv pip install flask flask-socketio 2>/dev/null || true
    
    # Install laakhay-data in editable mode from local path
    if [ -d "../data" ]; then
        uv pip install -e ../data 2>/dev/null || true
        echo "✅ laakhay-data installed in editable mode"
    else
        echo "⚠️  Warning: ../data directory not found. Using PyPI version."
        uv pip install laakhay-data 2>/dev/null || true
    fi
else
    echo "📦 Production mode: Using PyPI packages"
    uv pip install laakhay-data flask flask-socketio 2>/dev/null || true
fi

echo ""
echo "📊 Features:"
echo "  ✅ Real-time Liquidations"
echo "  ✅ Open Interest Monitoring"
echo "  ✅ Order Book Analysis"
echo "  ✅ Live Trade Stream"
echo ""
echo "🌐 Access the app at: http://localhost:6969"
echo ""

# Check if DATA_PROVIDER is set
if [ -z "$DATA_PROVIDER" ]; then
    echo "📌 Using default provider: Binance"
    echo "   To use Bybit: export DATA_PROVIDER=bybit"
else
    echo "📌 Using provider: $DATA_PROVIDER"
fi
echo ""

# Run the app with uv
if command -v uv &> /dev/null; then
    if [ "$MODE" = "dev" ]; then
        echo "🔥 Hot reload enabled - changes in app.py and ../data will auto-reload"
    fi
    echo "🚀 Starting server..."
    ENV=$MODE uv run python app.py
else
    echo "⚠️  Error: uv is required but not found."
    echo "   Install uv: curl -LsSf https://astral.sh/uv/install.sh | sh"
    exit 1
fi

