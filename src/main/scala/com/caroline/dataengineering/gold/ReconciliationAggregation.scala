package com.caroline.dataengineering.gold

import com.caroline.dataengineering.config.SparkConfig
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._

object ReconciliationAggregation {

  def aggregate(
                 transactionsPath: String,
                 settlementPath: String,
                 chargebackPath: String,
                 outputPath: String
               ): Unit = {
    val spark = SparkConfig.createSparkSession("Reconciliation Aggregation")

    val transactionsDF = spark.read.parquet(transactionsPath)
    val settlementDF = spark.read.parquet(settlementPath)
    val chargebackDF = spark.read.parquet(chargebackPath)

    // Aggregate chargebacks by merchant
    val chargebackAgg = chargebackDF
      .groupBy("merchant_id")
      .agg(
        count("transaction_id").as("chargeback_count"),
        sum("amount").as("chargeback_amount")
      )

    // Aggregate settlements by merchant, including average transaction-to-settlement lag
    val settlementWithLag = settlementDF
      .join(
        transactionsDF.select(
          col("transaction_id"),
          col("transaction_datetime")
        ),
        Seq("transaction_id"),
        "left"
      )
      .withColumn("settlement_lag_days",
        datediff(col("settlement_date"), col("transaction_datetime")))

    val settlementAgg = settlementWithLag
      .groupBy("merchant_id")
      .agg(
        count("transaction_id").as("settled_count"),
        sum("gross_amount").as("total_gross_amount"),
        sum("fee_amount").as("total_fee_amount"),
        sum("net_amount").as("total_net_amount"),
        avg("settlement_lag_days").as("avg_settlement_lag_days")
      )

    // Count total transactions by merchant (used to calculate chargeback rate)
    val transactionsAgg = transactionsDF
      .groupBy("merchant_id")
      .agg(count("transaction_id").as("total_transactions"))

    val reconciliationDF = transactionsAgg
      .join(settlementAgg, Seq("merchant_id"), "left")
      .join(chargebackAgg, Seq("merchant_id"), "left")
      .na.fill(0, Seq("chargeback_count", "chargeback_amount", "settled_count",
        "total_gross_amount", "total_fee_amount", "total_net_amount"))
      .withColumn("chargeback_rate",
        round(col("chargeback_count") / col("total_transactions"), 4))
      .withColumn("net_revenue",
        col("total_net_amount") - col("chargeback_amount"))
      .orderBy(desc("net_revenue"))

    reconciliationDF
      .write
      .mode(SaveMode.Overwrite)
      .partitionBy("merchant_id")
      .parquet(outputPath)

    println(s"Reconciliation aggregation complete. Merchants: ${reconciliationDF.count()}")
    reconciliationDF.show(10, truncate = false)
  }
}
