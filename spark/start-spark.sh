#!/bin/bash

if [ "$SPARK_MODE" == "master" ]; then
    echo "Starting Spark Master..."
    $SPARK_HOME/sbin/start-master.sh
    tail -f $SPARK_HOME/logs/*
elif [ "$SPARK_MODE" == "worker" ]; then
    echo "Starting Spark Worker..."
    $SPARK_HOME/sbin/start-worker.sh $SPARK_MASTER
    tail -f $SPARK_HOME/logs/*
else
    echo "SPARK_MODE not set, keeping container alive..."
    tail -f /dev/null
fi