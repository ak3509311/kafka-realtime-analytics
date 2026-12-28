"""Output sink management for streaming queries."""

from pyspark.sql import DataFrame


class SinkWriter:
    def __init__(self, config: dict):
        self.config = config
        self.checkpoint_base = config.get("processing", {}).get("checkpoint_path", "/tmp/checkpoints/")

    def write_stream(self, df: DataFrame, name: str, output_mode: str = "update"):
        sink_type = self.config.get("sinks", {}).get(name, "console")
        checkpoint = f"{self.checkpoint_base}/{name}"

        if sink_type == "kafka":
            kafka_cfg = self.config.get("kafka", {})
            return (
                df.selectExpr("to_json(struct(*)) AS value")
                .writeStream.format("kafka")
                .option("kafka.bootstrap.servers", kafka_cfg.get("bootstrap_servers"))
                .option("topic", kafka_cfg.get("output_topic", f"processed-{name}"))
                .option("checkpointLocation", checkpoint)
                .outputMode(output_mode)
                .start()
            )
        elif sink_type == "parquet":
            return (
                df.writeStream.format("parquet")
                .option("path", f"/data/output/{name}/")
                .option("checkpointLocation", checkpoint)
                .outputMode("append")
                .start()
            )
        else:
            return (
                df.writeStream.format("console")
                .option("truncate", "false")
                .option("checkpointLocation", checkpoint)
                .outputMode(output_mode)
                .start()
            )
