import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;

import java.util.Properties;

public class TaxiKafkaConsumer_Anomaly {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // =========================
        // Kafka Configuration
        // =========================

        Properties properties = new Properties();

        properties.setProperty(
                "bootstrap.servers",
                "localhost:9092"
        );

        properties.setProperty(
                "group.id",
                "taxi-anomaly"
        );

        FlinkKafkaConsumer<String> consumer =
                new FlinkKafkaConsumer<>(
                        "taxi_trips",
                        new SimpleStringSchema(),
                        properties
                );

        DataStream<String> stream =
                env.addSource(consumer);

        // =========================
        // Anomaly Detection
        // =========================

        DataStream<String> anomalies =
                stream.map(
                        new MapFunction<String, String>() {

                            @Override
                            public String map(String line) {

                                try {

                                    // Extract values from JSON

                                    String distance =
                                            line.split(
                                                    "\"trip_distance\":"
                                            )[1]
                                            .split(",")[0]
                                            .trim();

                                    String duration =
                                            line.split(
                                                    "\"trip_duration_minutes\":"
                                            )[1]
                                            .split("}")[0]
                                            .trim();

                                    double tripDistance =
                                            Double.parseDouble(distance);

                                    double tripDuration =
                                            Double.parseDouble(duration);

                                    // =========================
                                    // Anomaly Rules
                                    // =========================

                                    if (tripDistance > 100) {

                                        return "ANOMALY | "
                                                + "Reason=Extreme Distance"
                                                + " | Distance="
                                                + tripDistance
                                                + " | Duration="
                                                + tripDuration;

                                    }

                                    if (tripDuration > 300) {

                                        return "ANOMALY | "
                                                + "Reason=Extreme Duration"
                                                + " | Distance="
                                                + tripDistance
                                                + " | Duration="
                                                + tripDuration;

                                    }

                                    if (tripDistance > 0
                                            && tripDuration < 1) {

                                        return "ANOMALY | "
                                                + "Reason=Very Short Duration"
                                                + " | Distance="
                                                + tripDistance
                                                + " | Duration="
                                                + tripDuration;
                                    }

                                    return null;

                                } catch (Exception e) {

                                    return null;
                                }
                            }
                        }
                );

        // Remove normal records

        anomalies
                .filter(
                        value -> value != null
                )
                .print();

        // =========================
        // Execute Flink Job
        // =========================

        env.execute(
                "NYC Taxi Anomaly Detection"
        );
    }
}
