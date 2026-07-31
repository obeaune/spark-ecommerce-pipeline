package com.caroline.dataengineering.silver

import com.caroline.dataengineering.config.SparkConfig
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._

object SettlementTransformation {

  def transform(inputPath: String, outputPath: String): Unit = {
    val spark = SparkConfig.createSparkSession("Silver Settlement Transformation")

    val bronzeDF = spark.read.parquet(inputPath)

    val silverDF = bronzeDF
      .withColumn("gross_amount",
        (col("gross_value_cents").cast("long") / 100).cast("decimal(15,2)"))
      .withColumn("fee_amount",
        (col("fee_cents").cast("long") / 100).cast("decimal(15,2)"))
      .withColumn("net_amount",
        (col("net_value_cents").cast("long") / 100).cast("decimal(15,2)"))
      .withColumn("settlement_date_parsed",
        to_date(col("settlement_date"), "yyyyMMdd"))
      .drop("gross_value_cents", "fee_cents", "net_value_cents", "settlement_date")
      .withColumnRenamed("settlement_date_parsed", "settlement_date")
      .withColumn("year", year(col("settlement_date")))
      .withColumn("month", month(col("settlement_date")))

    silverDF
      .write
      .mode(SaveMode.Overwrite)
      .partitionBy("year", "month")
      .parquet(outputPath)

    println(s"Silver settlement transformation complete. Records: ${silverDF.count()}")
  }
}