# Kafka + Spark Structured Streaming ETL Lab

This lab streams a small order dataset through Kafka and applies real ETL stages:

```text
CSV dataset
  -> Kafka orders_raw
  -> Spark Extract
  -> Transform / validate
  -> Clean orders_clean + Parquet
  -> Quarantine invalid orders
  -> 1-minute window aggregates
```

## Run

Start Kafka 3.7 in KRaft mode, then:

```bash
cd /home/ubuntu/git_practice/my_project
chmod +x setup_topics.sh produce_orders.sh
./setup_topics.sh
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.2 kafka_orders_etl.py
```

In another terminal, send the CSV records:

```bash
cd /home/ubuntu/git_practice/my_project
./produce_orders.sh
```

The Spark terminal should show clean records, quarantined records, and the latest one-minute counts.

Inspect the generated data:

```bash
find data/clean_orders -type f | sort | head
find data/quarantine -type f | sort | head
```

Inspect Kafka output topics:

```bash
/home/ubuntu/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders_clean --from-beginning

/home/ubuntu/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders_quarantine --from-beginning
```
