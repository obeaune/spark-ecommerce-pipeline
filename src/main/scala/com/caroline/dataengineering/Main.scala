package com.caroline.dataengineering

import com.caroline.dataengineering.bronze.{BronzeIngestion, DataValidator}
import com.caroline.dataengineering.silver.{SilverTransformation, SettlementTransformation, ChargebackTransformation}
import com.caroline.dataengineering.gold.{GoldAggregation, ReconciliationAggregation}
import com.caroline.dataengineering.config.{AppConfig, SparkConfig}

object Main {

  def main(args: Array[String]): Unit = {
    val spark = SparkConfig.createSparkSession("Ecommerce Pipeline")
    val basePath = AppConfig.basePath

    val transactionsFile = if (args.nonEmpty) args(0) else s"$basePath/input/transactions_20260731.txt"
    val settlementFile   = if (args.length > 1) args(1) else s"$basePath/input/settlement_20260731.txt"
    val chargebackFile   = if (args.length > 2) args(2) else s"$basePath/input/chargeback_20260731.txt"

    try {
      println("=== Starting Ecommerce Pipeline ===")

      // --- Transactions flow ---
      println("\n[1/6] Bronze ingestion (transactions)...")
      BronzeIngestion.ingest(
        inputPath = transactionsFile,
        outputPath = s"$basePath/bronze/transactions"
      )

      println("\n[1.5/6] Data validation (transactions)...")
      val bronzeDF = spark.read.parquet(s"$basePath/bronze/transactions")
      val validationResult = DataValidator.validate(bronzeDF)
      println(s"  Total records:   ${validationResult.totalRecords}")
      println(s"  Valid records:   ${validationResult.validRecords}")
      println(s"  Invalid records: ${validationResult.invalidRecords}")

      val validDF = DataValidator.filterValid(bronzeDF)
      validDF.write.mode(org.apache.spark.sql.SaveMode.Overwrite)
        .parquet(s"$basePath/bronze/transactions_validated")

      println("\n[2/6] Silver transformation (transactions)...")
      SilverTransformation.transform(
        inputPath = s"$basePath/bronze/transactions",
        outputPath = s"$basePath/silver/transactions"
      )

      // --- Settlement flow ---
      println("\n[3/6] Bronze + Silver (settlement)...")
      BronzeIngestion.ingestSettlement(
        inputPath = settlementFile,
        outputPath = s"$basePath/bronze/settlement"
      )
      SettlementTransformation.transform(
        inputPath = s"$basePath/bronze/settlement",
        outputPath = s"$basePath/silver/settlement"
      )

      // --- Chargeback flow ---
      println("\n[4/6] Bronze + Silver (chargeback)...")
      BronzeIngestion.ingestChargeback(
        inputPath = chargebackFile,
        outputPath = s"$basePath/bronze/chargeback"
      )
      ChargebackTransformation.transform(
        inputPath = s"$basePath/bronze/chargeback",
        outputPath = s"$basePath/silver/chargeback"
      )

      // --- Gold ---
      println("\n[5/6] Gold aggregation (transactions)...")
      GoldAggregation.aggregate(
        inputPath = s"$basePath/silver/transactions",
        outputPath = s"$basePath/gold/merchants"
      )

      println("\n[6/6] Gold reconciliation (transactions + settlement + chargeback)...")
      ReconciliationAggregation.aggregate(
        transactionsPath = s"$basePath/silver/transactions",
        settlementPath = s"$basePath/silver/settlement",
        chargebackPath = s"$basePath/silver/chargeback",
        outputPath = s"$basePath/gold/reconciliation"
      )

      println("\n=== Pipeline completed successfully! ===")

    } catch {
      case e: Exception =>
        println(s"\n[ERROR] Pipeline failed: ${e.getMessage}")
        throw e
    } finally {
      spark.stop()
    }
  }
}
