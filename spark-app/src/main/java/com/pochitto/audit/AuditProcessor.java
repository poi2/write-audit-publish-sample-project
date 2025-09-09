package com.pochitto.audit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pochitto.audit.model.RequestEvent;
import com.pochitto.audit.service.AuditService;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.concurrent.TimeoutException;

public class AuditProcessor {
    private static final Logger logger = LoggerFactory.getLogger(AuditProcessor.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static void main(String[] args) throws StreamingQueryException, TimeoutException {
        // Spark設定
        SparkConf conf = new SparkConf()
                .setAppName("PochittoEhonAuditProcessor")
                .setMaster("spark://spark-master:7077")
                .set("spark.sql.adaptive.enabled", "true")
                .set("spark.sql.adaptive.coalescePartitions.enabled", "true");

        SparkSession spark = SparkSession.builder()
                .config(conf)
                .getOrCreate();

        logger.info("Starting Pochitto Ehon Audit Processor");

        try {
            // Kafkaからのストリーミング読み込み設定
            Dataset<Row> kafkaStream = spark.readStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", "kafka:9092")
                    .option("subscribe", "request-events")
                    .option("startingOffsets", "latest")
                    .load();

            // メッセージを文字列として取得し、JSON解析
            Dataset<Row> events = kafkaStream
                    .select(functions.col("value").cast(DataTypes.StringType).alias("json_value"))
                    .filter(functions.col("json_value").isNotNull());

            // ストリーミング処理を定義
            StreamingQuery query = events
                    .writeStream()
                    .foreachBatch((batchDF, batchId) -> {
                        logger.info("Processing batch: {}", batchId);
                        
                        // データベース接続を作成
                        try (Connection dbConnection = createDatabaseConnection()) {
                            AuditService auditService = new AuditService(dbConnection);
                            
                            // 各行を処理
                            batchDF.collect().forEach(row -> {
                                try {
                                    String jsonValue = row.getAs("json_value");
                                    processEventMessage(jsonValue, auditService, spark);
                                } catch (Exception e) {
                                    logger.error("Error processing row: ", e);
                                }
                            });
                        } catch (SQLException e) {
                            logger.error("Database connection error: ", e);
                        }
                    })
                    .outputMode("append")
                    .trigger(org.apache.spark.sql.streaming.Trigger.ProcessingTime("10 seconds"))
                    .start();

            // ストリーミング処理を継続
            query.awaitTermination();

        } catch (Exception e) {
            logger.error("Error in main processing: ", e);
        } finally {
            spark.stop();
        }
    }

    private static void processEventMessage(String jsonMessage, AuditService auditService, SparkSession spark) {
        try {
            logger.debug("Processing message: {}", jsonMessage);
            
            // DebeziumのCDCメッセージから実際のイベントデータを抽出
            JsonNode rootNode = objectMapper.readTree(jsonMessage);
            JsonNode afterNode = rootNode.get("payload").get("after");
            
            if (afterNode == null) {
                logger.warn("No 'after' data found in message");
                return;
            }

            // RequestEventオブジェクトに変換
            RequestEvent event = objectMapper.treeToValue(afterNode, RequestEvent.class);
            
            // REQUEST_CREATEDイベントのみ処理
            if (!"REQUEST_CREATED".equals(event.getEventType())) {
                logger.debug("Skipping non-REQUEST_CREATED event: {}", event.getEventType());
                return;
            }

            logger.info("Processing REQUEST_CREATED event: {}", event.getRequestId());

            // 監査処理実行
            RequestEvent resultEvent = auditService.processRequest(event);

            // 結果をKafkaに送信
            publishResultToKafka(resultEvent, spark);

            logger.info("Completed processing request: {} -> {}", 
                event.getRequestId(), resultEvent.getEventType());

        } catch (Exception e) {
            logger.error("Error processing event message: ", e);
        }
    }

    private static void publishResultToKafka(RequestEvent resultEvent, SparkSession spark) {
        try {
            String jsonResult = objectMapper.writeValueAsString(resultEvent);
            logger.debug("Publishing result to Kafka: {}", jsonResult);

            // 結果をKafkaに送信
            Dataset<Row> resultDF = spark.createDataFrame(
                java.util.Collections.singletonList(
                    org.apache.spark.sql.RowFactory.create(jsonResult)
                ),
                DataTypes.createStructType(java.util.Collections.singletonList(
                    DataTypes.createStructField("value", DataTypes.StringType, false)
                ))
            );

            resultDF.write()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", "kafka:9092")
                    .option("topic", "request-events")
                    .save();

            logger.info("Published result event: {} for request: {}", 
                resultEvent.getEventType(), resultEvent.getRequestId());

        } catch (Exception e) {
            logger.error("Error publishing result to Kafka: ", e);
        }
    }

    private static Connection createDatabaseConnection() throws SQLException {
        String url = "jdbc:postgresql://postgres:5432/pochitto_ehon_db";
        String username = "postgres";
        String password = "postgres";
        
        return DriverManager.getConnection(url, username, password);
    }
}