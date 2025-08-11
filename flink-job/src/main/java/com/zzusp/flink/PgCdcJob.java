package com.zzusp.flink;

import com.alibaba.fastjson2.JSONObject;
import io.r2dbc.pool.ConnectionPool;
import io.r2dbc.pool.ConnectionPoolConfiguration;
import io.r2dbc.postgresql.PostgresqlConnectionConfiguration;
import io.r2dbc.postgresql.PostgresqlConnectionFactory;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.opensearch.sink.BulkResponseInspector;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.http.HttpHost;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.client.Requests;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class PgCdcJob {

    static PostgresqlConnectionFactory connectionFactory = new PostgresqlConnectionFactory(
            PostgresqlConnectionConfiguration.builder()
                    .host("postgres")
                    .port(5432)
                    .database("flink")
                    .schema("public")
                    .username("flink_user")
                    .password("FlinkPwd013!@")
                    .build());
    static ConnectionPoolConfiguration poolConfig = ConnectionPoolConfiguration.builder(connectionFactory)
            .maxIdleTime(Duration.ofMinutes(30))
            .maxSize(20)
            .initialSize(5)
            .maxCreateConnectionTime(Duration.ofSeconds(10))
            .build();
    static ConnectionPool connectionPool = new ConnectionPool(poolConfig);

    public static void main(String[] args) throws Exception {
        System.out.println("=======================================");
        System.out.println(String.join(",", args));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();


        Properties properties = new Properties();
        properties.setProperty("publication.autocreate.mode", "disabled");
        properties.setProperty("publication.name", "flink_cdc_pub");

        PostgresSourceBuilder.PostgresIncrementalSource<String> source = PostgresSourceBuilder.PostgresIncrementalSource.<String>builder()
                .hostname("postgres")
                .port(5432)
                // 数据库名
                .database("flink")
                // Schema名
                .schemaList("public")
                // 要监听的表
                .tableList("public.users")
                .username("flink_user")
                .password("FlinkPwd013!@")
                // PostgreSQL 13+ 使用
                .decodingPluginName("pgoutput")
                .debeziumProperties(properties)
                // 复制槽名称（唯一）
                .slotName("flink_users_slot")
                // JSON格式解析
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStream<String> cdcStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Postgres CDC Source");

        // 2. 关联查询关联表，补充缺少字段信息
        DataStream<String> enrichedStream = AsyncDataStream.unorderedWait(
                cdcStream,
                new EnrichmentAsyncFunction(),
                15000, // 超时时间 (ms)
                TimeUnit.MILLISECONDS,
                20   // 最大并发请求数
        );

        // 3. 转换数据格式
        DataStream<Map<String, Object>> esDataStream = enrichedStream.map(json -> {
            System.out.println("=====> " + json);
            JSONObject root = JSONObject.parseObject(json);

            Map<String, Object> result = new HashMap<>();

            // 提取操作类型
            String op = root.getString("op");
            result.put("op", op);

            // 提取主键 (根据表结构修改)
            String docId = root.getJSONObject("after").getString("id");
            if (docId == null || docId.isEmpty()) {
                docId = root.getJSONObject("before").getString("id");
            }
            result.put("id", docId);

            // 构建文档内容
            JSONObject payload = "c".equals(op) || "u".equals(op) ?
                    root.getJSONObject("after") : root.getJSONObject("before");

            Map<String, Object> sourceMap = payload == null ? new HashMap<>(8) : payload.toJavaObject(Map.class);
            result.put("sourceMap", root.getString("address"));
            result.put("source", sourceMap);

            // 添加元数据
            result.put("@timestamp", root.getLong("ts_ms"));

            return result;
        }).returns(
                Types.MAP(Types.STRING, Types.GENERIC(Object.class))
        );
        esDataStream.print();

        // 3. 添加 Sink
        esDataStream.sinkTo(
                // 配置 OpenSearch Sink
                new Opensearch2SinkBuilder<Map<String, Object>>()
                        // Instructs the sink to emit after every element, otherwise they would be buffered
                        .setBulkFlushMaxActions(1)
                        .setHosts(new HttpHost("opensearch", 9200, "https"))
                        .setConnectionUsername("admin")
                        .setConnectionPassword("HiQsquare013:!")
                        .setConnectionRequestTimeout(5000)
                        .setConnectionTimeout(5000)
                        .setSocketTimeout(5000)
                        .setBulkResponseInspectorFactory(initContext -> {
                            final MetricGroup metricGroup = initContext.metricGroup();
                            metricGroup.addGroup("bulk").addGroup("result", "failed").counter("actions");
                            return (BulkResponseInspector) (request, response) -> {
                            };
                        })
                        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                        .setAllowInsecure(true)
                        .setEmitter(
                                (element, context, indexer) ->
                                        indexer.add(createIndexRequest(element)))
                        .build()
        );

        // 7. 执行任务
        env.execute("PostgreSQL to OpenSearch2 Sync");
    }

    private static IndexRequest createIndexRequest(Map<String, Object> element) {
        return Requests.indexRequest()
                .index("my-index")
                .id(element.get("id").toString())
                .source(element);
    }

    static class EnrichmentAsyncFunction extends RichAsyncFunction<String, String> {

        @Override
        public void asyncInvoke(String input, ResultFuture<String> resultFuture) {
            System.out.println("input: " + input);
            JSONObject obj = JSONObject.parseObject(input);
            // 提取主键 (根据表结构修改)
            String docId = null;
            try {
                docId = obj.getJSONObject("after").getString("id");
                if (docId == null || docId.isEmpty()) {
                    docId = obj.getJSONObject("before").getString("id");
                }
            } catch (Exception e) {
                resultFuture.complete(Collections.singletonList(input));
                return;
            }
            if (docId == null || docId.isEmpty()) {
                resultFuture.complete(Collections.singletonList(input));
                return;
            }
            Integer userId = Integer.parseInt(docId);
            // 1. 根据 input.id 异步查询外部数据
            CompletableFuture<String> future = Mono.from(connectionPool.create())
                    .flatMap(conn ->
                            Mono.from(conn.createStatement("SELECT * FROM address WHERE user_id = $1")
                                    .bind(0, userId)
                                    .execute())
                                    .flatMap(result ->
                                        Mono.from(result.map((row, meta) ->
                                                {
                                                    return (String) row.get("address");
                                                }
                                            )
                                        )
                                    )).toFuture();

            // 2. 组装结果并返回
            future.thenAccept(externalData -> {
                obj.put("address", externalData);
                System.out.println("complete: " + obj.toJSONString());
                resultFuture.complete(Collections.singleton(obj.toJSONString()));
            });
        }

    }
}
