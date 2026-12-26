# Big Data Lab 12 - Kafka

This is my Big Data Analytics lab work with Kafka and Spark.

The script sends sensor readings to Kafka topics, reads them back, and does a few things with the data in Spark:

- counts readings per sensor
- groups temperatures into 5 minute windows and finds the average
- handles a late event using a watermark, so old data does not change finished windows
- saves results to Parquet and resumes from a checkpoint after a restart
- removes duplicate records
- joins the readings with a small locations table

## How to run

You need Kafka running locally on port 9092, plus Python with `kafka-python` and `pyspark` installed.

```bash
python big_data_lab_12_kafka.py
```

Dayan Amjad
