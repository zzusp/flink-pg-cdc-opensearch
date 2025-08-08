package com.zzusp.flink;

//import com.ververica.cdc.connectors.postgres.source.PostgresSourceBuilder;
//import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;

import io.r2dbc.postgresql.PostgresqlConnectionFactory;
import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.spi.ConnectionFactories;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cdc.connectors.postgres.source.PostgresSourceBuilder;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.opensearch.sink.BulkResponseInspector;
import org.apache.flink.connector.opensearch.sink.Opensearch2SinkBuilder;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.conn.ssl.TrustAllStrategy;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.ssl.SSLContexts;
import org.opensearch.action.index.IndexRequest;
import org.opensearch.client.Requests;
import org.opensearch.client.RestClientBuilder;
import reactor.core.publisher.Mono;

import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public class PgCdcJob {

    public static void main(String[] args) throws Exception {
        System.out.println("=======================================");
        System.out.println(String.join(",", args));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        PostgresSourceBuilder.PostgresIncrementalSource<String> source = PostgresSourceBuilder.PostgresIncrementalSource.<String>builder()
                .hostname("postgres")
                .port(5432)
                // 数据库名
                .database("postgres")
                // Schema名
                .schemaList("public")
                // 要监听的表
                .tableList("public.users")
                .username("postgres")
                .password("ThePgpass013@!")
                // PostgreSQL 13+ 使用
                .decodingPluginName("pgoutput")
                // 复制槽名称（唯一）
                .slotName("flink_users_slot")
                // JSON格式解析
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStream<String> cdcStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Postgres CDC Source");

        PostgresqlConnectionFactory connectionFactory = (PostgresqlConnectionFactory) ConnectionFactories.get(
                "r2dbc:postgresql://user:password@host:5432/db"
        );
        EnrichmentAsyncFunction enrichmentAsyncFunction = new EnrichmentAsyncFunction(connectionFactory);
        DataStream<Map<String, Object>> enrichedStream = AsyncDataStream.unorderedWait(
                cdcStream,
                enrichmentAsyncFunction,
                5000, // 超时时间 (ms)
                TimeUnit.MILLISECONDS,
                100   // 最大并发请求数
        );

        // 3. 转换数据格式
        DataStream<Map<String, Object>> esDataStream = enrichedStream.map(json -> {
            ObjectMapper mapper = new ObjectMapper();
            System.out.println("=====> " + json);
            JsonNode root = mapper.readTree(mapper.writeValueAsString(json));

            Map<String, Object> result = new HashMap<>();

            // 提取操作类型
            String op = root.path("op").asText();
            result.put("op", op);

            // 提取主键 (根据表结构修改)
            String docId = root.path("after").path("id").asText();
            if (docId == null || docId.isEmpty()) {
                docId = root.path("before").path("id").asText();
            }
            result.put("id", docId);

            // 构建文档内容
            JsonNode payload = "c".equals(op) || "u".equals(op) ?
                    root.path("after") : root.path("before");

            Map<String, Object> sourceMap = mapper.convertValue(payload, Map.class);
            result.put("source", sourceMap);

            // 添加元数据
            result.put("@timestamp", root.path("ts_ms").asLong());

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

    private static RestClientBuilder.HttpClientConfigCallback createClientConfigCallback(
            final String username, final String password) {

        return (httpClientBuilder) -> {
            try {
                final CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                credentialsProvider.setCredentials(
                        AuthScope.ANY, new UsernamePasswordCredentials(username, password));

                return httpClientBuilder
                        .setDefaultCredentialsProvider(credentialsProvider)
                        .setSSLContext(
                                SSLContexts.custom()
                                        .loadTrustMaterial(new TrustAllStrategy())
                                        .build());
            } catch (final NoSuchAlgorithmException
                           | KeyStoreException
                           | KeyManagementException ex) {
                throw new RuntimeException(ex);
            }
        };
    }

    static class EnrichmentAsyncFunction extends RichAsyncFunction<String, Map<String, Object>> {
        private final PostgresqlConnectionFactory connectionFactory;
        private transient Mono<PostgresqlConnection> dbClient; // 异步数据库客户端

        EnrichmentAsyncFunction(PostgresqlConnectionFactory connectionFactory) {
            this.connectionFactory = connectionFactory;
        }

        @Override
        public void open(Configuration parameters) {
            dbClient = connectionFactory.create(); // 初始化异步客户端
        }

        @Override
        public void asyncInvoke(String input, ResultFuture<Map<String, Object>> resultFuture) {
            // 1. 根据 input.id 异步查询外部数据
            CompletableFuture<Map<String, Object>> future = Mono.from(connectionFactory.create())
                    .flatMap(conn ->
                            Mono.from(conn.createStatement("SELECT * FROM dim_table WHERE id = $1")
                                            .bind(0, 1)
                                            .execute())
                                    .flatMap(result ->
                                                    Mono.from(result.map((row, meta) ->
                                                                    {
                                                                        Map<String, Object> data = new HashMap<>(8);
                                                                        data.put("data",  row.get("name"));
                                                                        return data;
                                                                    }
                                                            )
                                                    )
                                    )).toFuture();

            // 2. 组装结果并返回
            future.thenAccept(externalData -> {
//                Map<String, Object> output = assemble(input, externalData); // 组装逻辑
                Map<String, Object> output = new HashMap<>(8);
                resultFuture.complete(Collections.singleton(output));
            });
        }
    }
}
