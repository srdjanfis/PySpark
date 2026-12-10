from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, from_json
from pyspark.sql.types import BooleanType, IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.appName("WikiStream100Demo").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("wiki", StringType()),
    StructField("type", StringType()),
    StructField("bot", BooleanType()),
    StructField("user", StringType()),
    StructField("title", StringType()),
    StructField("comment", StringType()),
    StructField(
        "length",
        StructType([
            StructField("old", IntegerType()),
            StructField("new", IntegerType()),
        ]),
    ),
])

raw_stream = (
    spark.readStream.format("socket")
    .option("host", "localhost")
    .option("port", 9999)
    .load()
)

# Stanje u memoriji koje čuva pristigle torke dok se ne skupi 100
buffer_torki = []
ukupno_primljeno = 0


def obradi_mikro_seriju(batch_df, batch_id):
    global buffer_torki, ukupno_primljeno

    # Preuzimamo sirove torke (JSON stringove) iz trenutne mikro-serije
    redovi = batch_df.collect()
    if not redovi:
        return

    for row in redovi:
        ukupno_primljeno += 1
        sirova_torka = row["value"]
        buffer_torki.append(sirova_torka)

        # 1. Ispis svake kompletne torke čim pristigne
        print(f"[{ukupno_primljeno}] {sirova_torka}")

        # 2. Čim se skupi tačno 100 novih torki, pravimo detaljnu tabelu
        if len(buffer_torki) == 100:
            print("\n" + "=" * 85)
            print(
                f"DETALJAN PREGLED POSLEDNJIH 100 TORKI (Ukupno obrađeno:"
                f" {ukupno_primljeno})"
            )
            print("=" * 85)

            # Pretvaramo poslednjih 100 torki u strukturirani DataFrame
            df_100 = spark.createDataFrame(
                [(x,) for x in buffer_torki], ["value"]
            )
            parsed_df = (
                df_100.select(from_json(col("value"), schema).alias("data"))
                .select("data.*")
                .withColumn("diff_bytes", col("length.new") - col("length.old"))
            )

            # Zbirna tabela kao u prvoj verziji (po projektu, tipu i bot statusu)
            statistika = (
                parsed_df.groupBy("wiki", "type", "bot")
                .count()
                .orderBy(desc("count"))
            )
            statistika.show(truncate=False)

            # Resetujemo bafer za sledećih 100 torki
            buffer_torki = []


query = (
    raw_stream.writeStream.foreachBatch(obradi_mikro_seriju)
    .trigger(processingTime="1 second")
    .start()
)

query.awaitTermination()
