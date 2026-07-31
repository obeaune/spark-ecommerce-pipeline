package com.caroline.dataengineering.bronze

import com.caroline.dataengineering.config.SparkConfig
import org.apache.spark.sql.SaveMode

object BronzeIngestion {

  def ingest(inputPath: String, outputPath: String): Unit = {
    val spark = SparkConfig.createSparkSession("Bronze Ingestion")

    import spark.implicits._

    val rawLines = spark.read.textFile(inputPath)

    val header  = rawLines.filter(_.startsWith("00"))
    val details = rawLines.filter(_.startsWith("01"))
    val trailer = rawLines.filter(_.startsWith("99"))

    val bronzeDF = details
      .map(line => (
        line.substring(0, 2),   // record_type
        line.substring(2, 18),  // transaction_id
        line.substring(18, 28), // merchant_id
        line.substring(28, 40), // value_cents
        line.substring(40, 54), // datetime
        line.substring(54, 56), // payment_type
        line.substring(56, 58), // installments
        line.substring(58, 60)  // status
      ))
      .toDF(
        "record_type",
        "transaction_id",
        "merchant_id",
        "value_cents",
        "datetime",
        "payment_type",
        "installments",
        "status"
      )

    bronzeDF
      .write
      .mode(SaveMode.Overwrite)
      .parquet(outputPath)

    println(s"Bronze ingestion complete. Records: ${bronzeDF.count()}")
  }

  def ingestSettlement(inputPath: String, outputPath: String): Unit = {
    val spark = SparkConfig.createSparkSession("Bronze Settlement Ingestion")
    import spark.implicits._

    val rawLines = spark.read.textFile(inputPath)
    val details = rawLines.filter(_.startsWith("02"))

    val bronzeDF = details
      .map(line => (
        line.substring(0, 2),   // record_type
        line.substring(2, 18),  // transaction_id
        line.substring(18, 28), // merchant_id
        line.substring(28, 40), // gross_value_cents
        line.substring(40, 50), // fee_cents
        line.substring(50, 62), // net_value_cents
        line.substring(62, 70)  // settlement_date (yyyyMMdd)
      ))
      .toDF(
        "record_type",
        "transaction_id",
        "merchant_id",
        "gross_value_cents",
        "fee_cents",
        "net_value_cents",
        "settlement_date"
      )

    bronzeDF.write.mode(SaveMode.Overwrite).parquet(outputPath)
    println(s"Bronze settlement ingestion complete. Records: ${bronzeDF.count()}")
  }

  def ingestChargeback(inputPath: String, outputPath: String): Unit = {
    val spark = SparkConfig.createSparkSession("Bronze Chargeback Ingestion")
    import spark.implicits._

    val rawLines = spark.read.textFile(inputPath)
    val details = rawLines.filter(_.startsWith("03"))

    val bronzeDF = details
      .map(line => (
        line.substring(0, 2),   // record_type
        line.substring(2, 18),  // transaction_id
        line.substring(18, 28), // merchant_id
        line.substring(28, 40), // value_cents
        line.substring(40, 42), // reason
        line.substring(42, 50), // chargeback_date (yyyyMMdd)
        line.substring(50, 62)  // protocol
      ))
      .toDF(
        "record_type",
        "transaction_id",
        "merchant_id",
        "value_cents",
        "reason",
        "chargeback_date",
        "protocol"
      )

    bronzeDF.write.mode(SaveMode.Overwrite).parquet(outputPath)
    println(s"Bronze chargeback ingestion complete. Records: ${bronzeDF.count()}")
  }
}