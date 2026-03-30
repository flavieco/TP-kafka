#!/bin/sh
kafka-storage.sh format -t `kafka-storage.sh random-uuid` -c /opt/kafka/config/server.properties --standalone
kafka-server-start.sh /opt/kafka/config/server.properties
