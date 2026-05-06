# TP9: Traitement par Lot et Streaming avec Apache Spark et Hadoop
#http://127.0.0.1:8888/lab/tree/Untitled.ipynb

## 📌 Description du projet

Ce projet a pour objectif de mettre en œuvre le traitement de données en **mode Batch** et **mode Streaming** en utilisant l’écosystème Big Data : **Hadoop, Spark et Docker**.

Nous avons réalisé :

* Traitement par lot (Batch Processing) avec Spark RDD
* Traitement en streaming (Structured Streaming)
* Exécution sur un cluster Hadoop (Docker)
* Test local et cluster

---

# 🟢 PARTIE 1 : HADOOP (HDFS + Cluster Setup)

## 🔧 1. Démarrage du cluster Hadoop

```bash
docker start hadoop-master hadoop-worker1 hadoop-worker2
```

## 🔧 2. الدخول إلى الماستر (master container)

```bash
docker exec -it hadoop-master bash
```

## 🔧 3. تشغيل خدمات Hadoop

```bash
./start-hadoop.sh
```

## 🔍 4. التحقق من تشغيل الخدمات

```bash
jps
```

يجب أن تظهر الخدمات التالية:

* NameNode
* DataNode
* ResourceManager
* NodeManager
* SecondaryNameNode

---

## 📁 5. إنشاء ملف وتجهيزه في HDFS

### إنشاء ملف محلي:

```bash
echo "Hello Spark Wordcount Hello Hadoop" > file1.txt
```

### رفع الملف إلى HDFS:

```bash
hdfs dfs -put file1.txt
```

---

## 📥 6. تشغيل Spark Batch (Scala / RDD)

```scala
val lines = sc.textFile("file1.txt")
val words = lines.flatMap(_.split("\\s+"))
val wc = words.map(w => (w, 1)).reduceByKey(_ + _)
wc.saveAsTextFile("file1.count")
```

---

## 📤 7. تحميل النتائج من HDFS

```bash
hdfs dfs -get file1.count
```

ستجد:

* part-00000
* part-00001

---

# 🟡 PARTIE 2 : SPARK (Batch + Streaming)

## ⚙️ 1. Spark Batch (Java - WordCount)

### 📦 بناء المشروع Maven

```xml
<groupId>spark.batch</groupId>
<artifactId>wordcount-spark</artifactId>
```

### ⚙️ إعداد Java version

```xml
<maven.compiler.source>1.8</maven.compiler.source>
<maven.compiler.target>1.8</maven.compiler.target>
```

### 📚 أهم dependencies

* spark-core
* slf4j

---

## 💻 2. تشغيل Spark Batch (Local mode)

### رفع الملف إلى HDFS

```bash
hdfs dfs -mkdir -p input
hdfs dfs -put purchases.txt input
```

### تشغيل job

```bash
spark-submit \
--class spark.batch.tp21.WordCountTask \
--master local \
wordcount-spark.jar \
input/purchases.txt \
out-spark
```

---

## ☁️ 3. تشغيل Spark على YARN (Cluster mode)

```bash
spark-submit \
--class spark.batch.tp21.WordCountTask \
--master yarn \
--deploy-mode cluster \
wordcount-spark.jar \
input/purchases.txt \
out-spark2
```

---

## 🔴 4. Spark Streaming (Structured Streaming)

### 📌 فكرة العمل

* قراءة البيانات من socket (port 9999)
* تقسيم النص إلى كلمات
* حساب عدد الكلمات بشكل لحظي
* عرض النتائج كل ثانية

---

## 📦 5. تشغيل netcat (مصدر البيانات)

```bash
nc -lk 9999
```

ثم نكتب مثلاً:

```
hello spark
hello world
spark streaming
```

---

## 💻 6. كود Spark Streaming (Python)

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split

spark = SparkSession.builder.appName("Streaming WordCount").getOrCreate()

lines = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", 9999) \
    .load()

words = lines.select(explode(split(lines.value, " ")).alias("word"))

wordCounts = words.groupBy("word").count()

query = wordCounts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()
```

---

## 📊 7. النتيجة

سيتم عرض النتائج على terminal بشكل مباشر:

```
+------+-----+
|word  |count|
+------+-----+
|hello |  5  |
|spark |  4  |
|world |  3  |
+------+-----+
```

---

# 🟣 Conclusion

This TP demonstrates:

* Batch processing using Spark RDD on Hadoop HDFS
* Real-time streaming using Spark Structured Streaming
* Integration between socket streaming and Spark engine
* Execution on both local and cluster (YARN) environments

---

# ✅ End of TP9
