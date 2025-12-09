#!/bin/bash
# Quick test script for echo server and client

set -e

echo "=== Beryl Echo Server Test ==="
echo ""

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Check if server is already running and kill it
PORT=8888
echo "Checking for existing processes on port $PORT..."
for i in {1..5}; do
    PID=$(lsof -t -i:$PORT 2>/dev/null || true)
    if [ -n "$PID" ]; then
        echo -e "${YELLOW}Found process $PID on port $PORT, killing...${NC}"
        kill -9 $PID 2>/dev/null || true
        sleep 1
    else
        break
    fi
done

# Final check
if lsof -Pi :$PORT -sTCP:LISTEN -t >/dev/null 2>&1 ; then
    echo -e "${RED}Error: Failed to free port $PORT${NC}"
    echo "Please manually kill the process: kill -9 \$(lsof -t -i:$PORT)"
    exit 1
fi
echo -e "${GREEN}Port $PORT is free${NC}"

# Build examples
echo "Building examples..."
cargo build --examples --quiet

# Start server in background
echo "Starting echo server..."
cargo run --example echo_server > /tmp/beryl_server.log 2>&1 &
SERVER_PID=$!

# Wait for server to start
echo "Waiting for server to start..."
MAX_WAIT=10
for i in $(seq 1 $MAX_WAIT); do
    sleep 1
    # Check if port is listening
    if lsof -Pi :$PORT -sTCP:LISTEN -t >/dev/null 2>&1 ; then
        echo -e "${GREEN}Server is listening on port $PORT${NC}"
        SERVER_READY=true
        break
    fi
    # Check if process died
    if ! kill -0 $SERVER_PID 2>/dev/null; then
        echo -e "${RED}Error: Server process died${NC}"
        echo "Server logs:"
        cat /tmp/beryl_server.log
        exit 1
    fi
done

if [ -z "$SERVER_READY" ]; then
    echo -e "${RED}Error: Server failed to start within ${MAX_WAIT} seconds${NC}"
    echo "Server logs:"
    cat /tmp/beryl_server.log
    kill $SERVER_PID 2>/dev/null || true
    exit 1
fi

echo -e "${GREEN}Server started (PID: $SERVER_PID)${NC}"
echo ""

# Run client tests
echo "Running echo client tests..."
echo ""

# Run client with timeout to prevent hanging
if timeout 30 cargo run --example echo_client 2>&1; then
    echo ""
    echo -e "${GREEN}✅ All tests passed!${NC}"
    TEST_RESULT=0
else
    EXIT_CODE=$?
    echo ""
    if [ $EXIT_CODE -eq 124 ]; then
        echo -e "${RED}✗ Tests timed out${NC}"
    else
        echo -e "${RED}✗ Tests failed (exit code: $EXIT_CODE)${NC}"
    fi
    TEST_RESULT=1
fi

# Cleanup
echo ""
echo "Stopping server..."
kill $SERVER_PID 2>/dev/null || true
wait $SERVER_PID 2>/dev/null || true

# Show server logs
echo ""
echo "Server logs:"
echo "---"
tail -20 /tmp/beryl_server.log 2>/dev/null || echo "No server logs"

exit $TEST_RESULT

