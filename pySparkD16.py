from pyspark.ml.regression import LinearRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Linearna regresija") \
    .getOrCreate()

# Primer: Napoved cene stanovanja glede na velikost
data = spark.createDataFrame([
    (35, 105000),
    (40, 120000),
    (45, 130000),
    (50, 150000),
    (55, 165000),
    (60, 175000),
    (65, 190000),
    (70, 205000),
    (75, 215000),
    (80, 230000),
    (85, 245000),
    (90, 255000),
    (95, 270000),
    (100, 285000),
    (105, 295000),
    (110, 310000),
    (115, 325000),
    (120, 340000),
    (125, 350000),
    (130, 365000),
    (135, 380000),
    (140, 395000),
    (145, 410000),
    (150, 425000),
    (160, 450000)
], ["velikost_m2", "cena"])

# Feature engineering: združi feature-je v vektor
assembler = VectorAssembler(
    inputCols=["velikost_m2"],
    outputCol="features"
)
data = assembler.transform(data)

data.show(truncate=False)

# Split na train/test
train, test = data.randomSplit([0.85, 0.15], seed=42)

# Treniraj model
lr = LinearRegression(featuresCol="features", labelCol="cena")
model = lr.fit(train)

# Napovedi
predictions = model.transform(test)
predictions.select("velikost_m2", "cena", "prediction").show()

# Evaluacija
print(f"Koeficient: {model.coefficients[0]:.2f}")
print(f"Intercept: {model.intercept:.2f}")
print(f"RMSE: {model.summary.rootMeanSquaredError:.2f}")
