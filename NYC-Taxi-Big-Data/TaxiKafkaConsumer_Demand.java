import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;

import java.util.Properties;

public class TaxiKafkaConsumer_Demand {

    public static void main(String[] args) throws Exception {

        // =========================
        // Flink Environment
        // =========================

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
                "taxi-flink-demand"
        );

        // =========================
        // Kafka Consumer
        // =========================

        FlinkKafkaConsumer<String> consumer =
                new FlinkKafkaConsumer<>(
                        "taxi_trips",
                        new SimpleStringSchema(),
                        properties
                );

        DataStream<String> stream =
                env.addSource(consumer);

        // =========================
        // Extract PULocationID
        // =========================

        DataStream<Tuple2<String, Integer>> tripsByLocation =
                stream.map(
                        new MapFunction<String, Tuple2<String, Integer>>() {

                            @Override
                            public Tuple2<String, Integer> map(String line) {

                                int start =
                                        line.indexOf("PULocationID");

                                int colon =
                                        line.indexOf(":", start);

                                int comma =
                                        line.indexOf(",", colon);

                                String location =
                                        line.substring(
                                                colon + 1,
                                                comma
                                        ).replaceAll(
                                                "[^0-9]",
                                                ""
                                        );

                                return new Tuple2<>(
                                        location,
                                        1
                                );
                            }
                        }
                );

        // =========================
        // Calculate Demand
        // Last 1 Minute
        // =========================

        DataStream<Tuple2<String, Integer>> demand =
                tripsByLocation
                        .keyBy(0)
                        .timeWindow(Time.minutes(1))
                        .sum(1);

        // =========================
        // Convert Result to String
        // =========================

        DataStream<String> output =
                demand.map(
                        new MapFunction<Tuple2<String, Integer>, String>() {

                            @Override
                            public String map(
                                    Tuple2<String, Integer> value) {

                                return value.f0 + "," + value.f1;
                            }
                        }
                );

        // =========================
        // Send Demand to Kafka
        // =========================

        FlinkKafkaProducer<String> producer =
                new FlinkKafkaProducer<>(
                        "taxi_demand",
                        new SimpleStringSchema(),
                        properties
                );

        output.addSink(producer);

        // =========================
        // Execute
        // =========================

        env.execute(
                "NYC Taxi Real-Time Demand"
        );
    }
}
