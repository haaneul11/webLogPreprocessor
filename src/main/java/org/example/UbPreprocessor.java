package org.example;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class UbPreprocessor {
    public static void main(String[] args) {

        // 1. sparkSession
        SessionManager mySessionMgr = new SessionManager();
        SparkSession spark = mySessionMgr.getSparkSession();

        // 2. neo4j setting
        // 이 코드는 그냥 외워서 가져다 쓰는 코드
        spark.conf().set("spark.neo4j.bolt.url", "bolt://localhost:7687"); // Neo4j Bolt URL
        spark.conf().set("spark.neo4j.bolt.user", "neo4j"); // Neo4j 사용자
        spark.conf().set("spark.neo4j.bolt.password", "password"); // Neo4j 비밀번호

        // 3. read from kafka (카프카에서 데이터를 가져와서 spark에서 사용하는 데이터 형태로 하나의 큰 테이블로 가져오는 방식
        KafkaConsumer kafkaConsumer = new KafkaConsumer(spark);
        Dataset<String> originalDataset = kafkaConsumer.readFromKafka("ublog");

        // 4 process (ub journey를 사용자별로 묶고, indicator로 구분해서 나열하는 처리 방식  e.g) /home, /category/fashion, /product/25
        WebLogProcessor webLogProcessor = new WebLogProcessor();
        // weblog entity 형태로 변환
        Dataset<WebLog> webLogDataset = webLogProcessor.mapToWeblog(originalDataset);
        Dataset<Row> sessionizedLog = webLogProcessor.assignSession(webLogDataset);
        Dataset<Row> groupingLog = webLogProcessor.groupingLog(sessionizedLog);
        Dataset<Row> transformLog = webLogProcessor.transformUrlData(groupingLog);


        // 5. neo4j data insert

        // 6. output (csv file)
        transformLog.write().option("header", "true")
                .mode("overwrite")
                .csv("/Users/haneul/sampleData");


        // 7. session stop
        spark.close();

    }
}