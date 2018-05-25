# 背景

使用Spring Cloud Stream中对Kafka Stream的API进行记录。

参考文档：https://docs.confluent.io/current/streams/developer-guide/dsl-api.html


# Branch 
#### KStream → KStream[]
Branch的核心作用是对Stream进行数组的split。对于符合要求的Stream进行返回，对于不符合的Stream直接丢掉。



### 代码样例

#### 输入内容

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

### 测试输出

``` shell
key:   null
value: A
2018-05-23 11:38:17.457  INFO 94109 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=a, count=1, start=Wed May 23 11:36:40 CST 2018, end=Wed May 23 11:38:20 CST 2018)
key:   null
value: B
2018-05-23 11:38:22.745  INFO 94109 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=b, count=1, start=Wed May 23 11:38:20 CST 2018, end=Wed May 23 11:40:00 CST 2018)
2018-05-23 11:38:24.834  INFO 94109 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=you, count=1, start=Wed May 23 11:38:20 CST 2018, end=Wed May 23 11:40:00 CST 2018)
```

# Filter
#### KStream → KStream
对于数据的Filter处理。



### 代码样例
#### 输入内容：
<null, "filter your love">
``` java
        /**
         * Filter
         *
         * @param stream
         */
        void filter(KStream<Object, String> stream) {
            KStream<Object, String> onlyPositives = stream.filter((key, value) ->
                    // 仅仅会输出由“filter”开头的文字序列，如<null,"filter my sentences">
                    value.startsWith("filter")
            );
            print(onlyPositives);
        }


```

### 测试结果

``` 
key:   null
value: filter your love
2018-05-23 13:23:05.834  INFO 94613 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=filter, count=1, start=Wed May 23 13:21:40 CST 2018, end=Wed May 23 13:23:20 CST 2018)
2018-05-23 13:23:05.834  INFO 94613 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=your, count=1, start=Wed May 23 13:21:40 CST 2018, end=Wed May 23 13:23:20 CST 2018)
2018-05-23 13:23:05.834  INFO 94613 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=love, count=1, start=Wed May 23 13:21:40 CST 2018, end=Wed May 23 13:23:20 CST 2018)
```

# Inverse Filter
Filter的 `Not` 操作，代码样例省略

# flatMap
#### KStream → KStream  
flatMap指对KStream的流中，对每一个<key,value>的数据进行key或者value的修改，并且可以修改其type。

### 代码样例
#### 输入内容
<null, "Hello">

``` java
        /**
         * FlatMap
         *
         * @param stream
         */
        void flatMap(KStream<Object, String> stream) {
            System.out.println("#### Before flatmap : -------------------");
            print(stream);
            KStream<Object, String> transformed = stream.flatMap(
                    // Here, we generate two output records for each input record.
                    // We also change the key and value types.
                    // Example: (345L, "Hello") -> ("HELLO", 1000), ("hello", 9000)
                    // flatmap对于<key,value>的key和value都可以进行数值的改变
                    (key, value) -> {
                        List<KeyValue<Object, String>> result = new LinkedList<>();
                        // 返回的类型是一个List<KeyValue<Object, String>>的类型
                        // 对于输入的一个内容，进行两个<key,value>的输出
                        // 第一个为 <"Hello", "1000">
                        // 第二个为 <"hello", "9000">
                        // 流数据返回成为两个<key, value>数据，详细请参考测试结果
                        result.add(KeyValue.pair(value.toUpperCase(), "1000"));
                        result.add(KeyValue.pair(value.toLowerCase(), "9000"));
                        return result;
                    }
            );
            System.out.println("#### After  flatmap : -------------------");
            print(transformed);
        }
```
### 测试结果

``` 
key:   null | value: Hello
key:   HELLO | value: 1000
key:   hello | value: 9000
2018-05-23 16:44:53.870  INFO 96170 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=hello, count=1, start=Wed May 23 16:43:20 CST 2018, end=Wed May 23 16:45:00 CST 2018)
```
# FlatMapValues

#### KStream → KStream
类似于flatMap操作，但是这个操作只针对于value进行修改

### 代码样例

#### 输入内容

<null, "this is a sentence and we can flat map vlalues">

``` java
 /**
         * FlatMapValues
         *
         * @param stream
         */
        private void flatMapValues(KStream<Object, String> stream) {
            // 对<key, value> 的value进行再次英文分词操作
            KStream<Object, String> words = stream.flatMapValues(value -> Arrays.asList(value.split("\\s+")));
            print(words);
        }
```

#### 测试结果

``` 
key:   null | value: this
key:   null | value: is
key:   null | value: a
key:   null | value: sentence
key:   null | value: and
key:   null | value: we
key:   null | value: can
key:   null | value: flat
key:   null | value: map
key:   null | value: vlalues
2018-05-23 23:22:34.876  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=this, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.900  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=is, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.901  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=a, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.902  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=sentence, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.902  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=and, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.902  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=we, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.902  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=can, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.903  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=flat, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.903  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=map, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
2018-05-23 23:22:34.904  INFO 97605 --- [-StreamThread-1] wc.WordCountApplication$WordsConsumer    : value: WordCount(word=vlalues, count=1, start=Wed May 23 23:21:40 CST 2018, end=Wed May 23 23:23:20 CST 2018)
```

# Foreach

对于stream的<key，value>内容进行for each的循环操作，并且不会进行类型返回（void）。

#### KStream → void

以上所有的打印均为foreach的例子，暂略例子


# ----------------------------我是分界线----------------------------

以上的例子可以看出，都是针对流式数据单条数据的format，重组等操作，然后再把新的流式数据打回到stream当中，而以下的操作就有“聚合操作”的概念了，即针对一系列的数据，或是某一时间段，或是某种特定类型的进行“成块”的数据的操作。

---


# GroupByKey

和名称一样，是使用`key`进行group by的操作，在group by的过程中，不可以对key进行修改。

#### KStream → KGroupedStream


