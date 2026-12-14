from pyspark.ml.classification import DecisionTreeClassifier, RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Dec trees radnom forest") \
    .getOrCreate()

data = spark.createDataFrame([
    (36.5, 120, 70, 0),
    (38.5, 140, 95, 1),
    (37.0, 125, 75, 0),
    (39.0, 150, 100, 1),
    (36.8, 118, 68, 0),
    (38.0, 135, 90, 1),
    (37.2, 122, 72, 0),
    (39.5, 155, 105, 1),
    (36.6, 116, 66, 0),
    (38.2, 142, 92, 1),
    (37.1, 128, 78, 0),
    (39.1, 148, 98, 1),
    (36.9, 121, 71, 0),
    (38.7, 145, 96, 1),
    (37.3, 124, 74, 0),
    (39.3, 158, 108, 1),
    (36.4, 115, 65, 0),
    (38.1, 138, 88, 1),
    (37.4, 130, 80, 0),
    (39.6, 160, 110, 1),
    (36.7, 119, 69, 0),
    (38.4, 144, 94, 1),
    (37.0, 126, 76, 0),
    (39.2, 152, 102, 1),
    (36.3, 112, 64, 0),
    (38.6, 147, 97, 1),
    (37.5, 132, 82, 0),
    (39.4, 156, 106, 1),
    (36.8, 117, 67, 0),
    (38.3, 141, 91, 1),
    (37.2, 127, 77, 0),
    (39.0, 149, 99, 1),
    (36.6, 123, 73, 0),
    (38.8, 154, 104, 1),
    (37.1, 120, 70, 0),
    (39.7, 162, 112, 1),
    (36.9, 124, 74, 0),
    (38.2, 136, 86, 1),
    (37.4, 129, 79, 0),
    (39.3, 151, 101, 1),
    (36.5, 114, 66, 0),
    (38.9, 157, 107, 1),
    (37.3, 131, 81, 0),
    (39.1, 146, 96, 1),
    (36.7, 122, 72, 0),
    (38.5, 143, 93, 1),
    (37.6, 134, 84, 0),
    (39.8, 165, 115, 1),
    (36.4, 118, 68, 0),
    (38.7, 150, 100, 1)
], ["temp", "pritisk", "puls", "bolezen"])

assembler = VectorAssembler(
    inputCols=["temp", "pritisk", "puls"],
    outputCol="features"
)
data = assembler.transform(data)
data.show()
train, test = data.randomSplit([0.8, 0.2], seed=42)

# Decision Tree
dt = DecisionTreeClassifier(featuresCol="features", labelCol="bolezen")
dt_model = dt.fit(train)
dt_pred = dt_model.transform(test)
dt_pred.show()

# Random Forest
rf = RandomForestClassifier(featuresCol="features", labelCol="bolezen", numTrees=120, maxDepth=15)
rf_model = rf.fit(train)
rf_pred = rf_model.transform(test)
rf_pred.show()

evaluator = MulticlassClassificationEvaluator(
    labelCol="bolezen",
    predictionCol="prediction",
    metricName="accuracy"
)

print(f"Decision Tree Accuracy: {evaluator.evaluate(dt_pred):.3f}")
print(f"Random Forest Accuracy: {evaluator.evaluate(rf_pred):.3f}")
