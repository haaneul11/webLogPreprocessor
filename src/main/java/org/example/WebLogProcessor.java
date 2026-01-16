package org.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

import static org.apache.spark.sql.functions.*;

public class WebLogProcessor {

    // data to object
    public Dataset<WebLog> mapToWeblog(Dataset<String> originalDataset) {

        return originalDataset.map((MapFunction<String, WebLog>) record -> {
            ObjectMapper objectMapper = new ObjectMapper();
            return objectMapper.readValue(record, WebLog.class);
        }, Encoders.bean(WebLog.class));
    }

    public Dataset<Row> assignSession(Dataset<WebLog> ublog) {
        WindowSpec windowSpec = Window.partitionBy("userId").orderBy("timestamp");

        Dataset<Row> logWithSession = ublog.withColumn("prev_ts", lag("timestamp", 1).over(windowSpec))
                .withColumn("session_flag", when(col("prev_ts").isNull() // 값이 없거나
                        .or(expr("unis_timestamp(timestamp) - unix_timestamp(prev_ts) > 1800")), 1) // gap 차이가 1800이상일 경우
                        .otherwise(0)); // 다른것으로 구분

        return logWithSession.withColumn(("session_id"), sum("session_flag").over(windowSpec));
    }

    // 문자 연결
    public Dataset<Row> groupingLog (Dataset<Row> sessionizedLog) {
        return sessionizedLog.groupBy("user_id", "session_id")
                .agg(collect_list("url").alias("url_path"));
    }

    // 변환을 해서 보내기
    public Dataset<Row> transformUrlData(Dataset<Row> groupingLog) {
        return groupingLog.withColumn("url_path", concat_ws(",", col("url_path")));
    }



    // 잘못된 데이터 걸러주는 메소드
    public Dataset<WebLog> filteringNoise(Dataset<WebLog> originalDataset) {
        WebLog myWebLog = new WebLog();
        if (myWebLog.getIpAddress() != null) {
            // 빼주기
        }
        return originalDataset;
    }
}
