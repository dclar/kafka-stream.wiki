# 背景

使用Spring Cloud Stream中对Kafka Stream的API进行记录。

参考文档：https://docs.confluent.io/current/streams/developer-guide/dsl-api.html


# Branch 

Branch的核心作用是对Stream进行数组的split。对于符合要求的Stream进行返回，对于不符合的Stream直接丢掉。

## KStream → KStream[]

考虑输入数据为以下的key-value

<null,"A">  
<null,"B">  
<null,"you">  

``` java
@Log
    @Configuration
    @EnableBinding(WordCountChannels.class)
    public static class WordsConsumer {

        @StreamListener
        public void process(@Input(WordCountChannels.WORDS_INBOUND) KStream<Object, String> words) {

            KTable<Windowed<String>, Long> count = words
                    .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+")))
                    .map((key, value) -> new KeyValue<>(value, value))
                    .groupByKey()
                    .windowedBy(TimeWindows.of(100_000))
                    .count(Materialized.as("word-counts"));

            count
                    .toStream()
                    .map((key, value) -> new KeyValue<>(null,
                            new WordCount(key.key(), value, new Date(key.window().start()), new Date(key.window().end()))))
                    .foreach((key, value) -> log.info("value: " + value));

            KStream<Object, String> stream = words;
            KStream<Object, String>[] branches = stream.branch(
                    // 输入的数据是<null,”A“> 则符合startsWith("A")，则形成KStream<null,"A">
                    (key, value) -> value.startsWith("A"), /* first predicate  */
                    // 输入的数据是<null,”B“> 则符合startsWith("B")，则形成KStream<null,"B">
                    (key, value) -> value.startsWith("B"), /* second predicate */
                    // 输入的数据是<null,“you”> 符合return false的条件则这一条stream的数据被丢弃
                    (key, value) -> false                 /* third predicate  */
            );

            // 这里的branchs应该是{branch[null,"A"],branch[null,"B"]}的数据，因为<null,“you”>已被放弃
            for (KStream<Object, String> branch : branches) {
                branch.foreach((k,v) -> {
                    System.out.println("key:   " + k);
                    System.out.println("value: " + v);
                });
            }

        }
    }
```

