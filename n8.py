from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StandardScaler, MinMaxScaler
from pyspark.ml.clustering import KMeans
import matplotlib.pyplot as plt

# Inicializacija Spark
spark = SparkSession.builder \
    .appName("KMeans Naloga") \
    .master("local[*]") \
    .getOrCreate()

# Podatki
data = spark.createDataFrame([
    (25, 30000, 5),
    (45, 80000, 20),
    (30, 50000, 10),
    (50, 90000, 25),
    (28, 35000, 6),
    (42, 75000, 18),
    (35, 60000, 12),
    (22, 28000, 4),
    (31, 52000, 9),
    (38, 65000, 14),
    (27, 33000, 7),
    (48, 85000, 22),
    (33, 55000, 11),
    (40, 70000, 16),
    (29, 40000, 8),
    (55, 95000, 28),
    (24, 32000, 5),
    (36, 62000, 13),
    (44, 78000, 19),
    (32, 48000, 10),
    (26, 37000, 6),
    (47, 88000, 23),
    (34, 58000, 12),
    (41, 73000, 17),
    (23, 29000, 4),
    (39, 68000, 15),
    (52, 92000, 26),
    (30, 45000, 9),
    (37, 64000, 14),
    (46, 82000, 21),
    (28, 36000, 7),
    (43, 76000, 18),
    (35, 59000, 12),
    (49, 87000, 24),
    (21, 25000, 3),
    (33, 53000, 11),
    (40, 71000, 16),
    (27, 34000, 6),
    (51, 91000, 27),
    (36, 61000, 13),
    (25, 31000, 5),
    (45, 79000, 20),
    (31, 47000, 9),
    (54, 94000, 27),
    (29, 39000, 8),
    (42, 74000, 17),
    (38, 66000, 15),
    (24, 30000, 4),
    (48, 84000, 22),
    (34, 57000, 11)
], ["starost", "dohodek", "nakupi"])

print("Podatki:")
data.show()

# 1. CLUSTERING (k=3)
print("\n1. K-Means clustering (k=3)...")

# Priprava features
assembler = VectorAssembler(
    inputCols=["starost", "dohodek", "nakupi"],
    outputCol="features_raw"
)
data = assembler.transform(data)

# Normalizacija
scaler = MinMaxScaler(inputCol="features_raw", outputCol="features")
data = scaler.fit(data).transform(data)
data.show(truncate=False)

# K-Means model
kmeans = KMeans(k=3, seed=42)
model = kmeans.fit(data)

# Napovedi
predictions = model.transform(data)
predictions.select("starost", "dohodek", "nakupi", "prediction").show()

print("\nŠtevilo po klastrih:")
predictions.groupBy("prediction").count().orderBy("prediction").show()

print("\nPovprečne vrednosti po klastrih:")
predictions.groupBy("prediction").agg(
    {"starost": "avg", "dohodek": "avg", "nakupi": "avg"}
).orderBy("prediction").show()

# 2. VIZUALIZACIJA
print("\n2. Vizualizacija klastrov...")

df_pandas = predictions.select("starost", "dohodek", "nakupi", "prediction").toPandas()

fig, axes = plt.subplots(1, 2, figsize=(14, 6))
fig.suptitle('K-Means Clustering (k=3)', fontsize=16, fontweight='bold')

colors = ['#FF6B6B', '#4ECDC4', '#45B7D1']

# Graf 1: Starost vs Dohodek
for i in range(3):
    cluster = df_pandas[df_pandas['prediction'] == i]
    axes[0].scatter(cluster['starost'], cluster['dohodek'],
                    c=colors[i], label=f'Klaster {i}', s=150, alpha=0.7, edgecolors='black')

axes[0].set_xlabel('Starost', fontsize=12)
axes[0].set_ylabel('Dohodek', fontsize=12)
axes[0].set_title('Starost vs Dohodek', fontsize=13, fontweight='bold')
axes[0].legend()
axes[0].grid(True, alpha=0.3)

# Graf 2: Nakupi vs Dohodek
for i in range(3):
    cluster = df_pandas[df_pandas['prediction'] == i]
    axes[1].scatter(cluster['nakupi'], cluster['dohodek'],
                    c=colors[i], label=f'Klaster {i}', s=150, alpha=0.7, edgecolors='black')

axes[1].set_xlabel('Število nakupov', fontsize=12)
axes[1].set_ylabel('Dohodek', fontsize=12)
axes[1].set_title('Nakupi vs Dohodek', fontsize=13, fontweight='bold')
axes[1].legend()
axes[1].grid(True, alpha=0.3)

plt.tight_layout()
plt.savefig('kmeans_clustering.png', dpi=150, bbox_inches='tight')
print("✓ Vizualizacija shranjena: kmeans_clustering.png")

plt.show()

spark.stop()