package com.caroline.dataengineering.silver

import com.caroline.dataengineering.config.SparkConfig
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._

object ChargebackTransformation {

  def transform(inputPath: String, outputPath: String): Unit = {
    val spark = SparkConfig.createSparkSession("Silver Chargeback Transformation")

    val bronzeDF = spark.read.parquet(inputPath)

    val silverDF = bronzeDF
      .withColumn("amount",
        (col("value_cents").cast("long") / 100).cast("decimal(15,2)"))
      .withColumn("chargeback_date_parsed",
        to_date(col("chargeback_date"), "yyyyMMdd"))
      .withColumn("reason_description",
        when(col("reason") === "01", "fraud")
          .when(col("reason") === "02", "not_recognized")
          .when(col("reason") === "03", "duplicate")
          .when(col("reason") === "04", "defective_product")
          .otherwise("unknown"))
      .drop("value_cents", "chargeback_date", "reason")
      .withColumnRenamed("chargeback_date_parsed", "chargeback_date")
      .withColumn("year", year(col("chargeback_date")))
      .withColumn("month", month(col("chargeback_date")))

    silverDF
      .write
      .mode(SaveMode.Overwrite)
      .partitionBy("year", "month")
      .parquet(outputPath)

    println(s"Silver chargeback transformation complete. Records: ${silverDF.count()}")
  }
}