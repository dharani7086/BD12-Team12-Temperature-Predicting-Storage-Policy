#!/bin/bash

set -euo pipefail

BASE_DIR="$HOME/BD12"
LOG_DIR="$BASE_DIR/results/logs"

mkdir -p "$LOG_DIR"

for round in 1 2 3 4
do
    echo "======================================"
    echo "TPC-DS REPEAT ROUND $round"
    echo "======================================"

    for query in Q1 Q3 Q6 Q7 Q9
    do
        echo ""
        echo "Running Query $query - Round $round"

        case "$query" in
            Q1)
                SCRIPT="load_tpcds_tables.py"
                ;;
            Q3)
                SCRIPT="run_tpcds_query3.py"
                ;;
            Q6)
                SCRIPT="run_tpcds_query6.py"
                ;;
            Q7)
                SCRIPT="run_tpcds_query7.py"
                ;;
            Q9)
                SCRIPT="run_tpcds_query9.py"
                ;;
        esac

        LOG_FILE="$LOG_DIR/${query}_round${round}.log"

        if ! python "$BASE_DIR/src/$SCRIPT" > "$LOG_FILE" 2>&1
        then
            echo "ERROR: Query $query failed in round $round"
            cat "$LOG_FILE"
            exit 1
        fi

        echo "Query $query completed successfully."
        tail -n 5 "$LOG_FILE"
    done
done

echo ""
echo "All repeated TPC-DS workloads completed."
