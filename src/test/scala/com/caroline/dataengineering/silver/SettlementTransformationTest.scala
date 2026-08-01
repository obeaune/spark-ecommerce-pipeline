package com.caroline.dataengineering.silver

import com.caroline.dataengineering.config.SparkConfig
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll
import org.apache.spark.sql.SparkSession

class SettlementTransformationTest extends AnyFunSuite with BeforeAndAfterAll {

  val spark: SparkSession = SparkConfig.createSparkSession("SettlementTransformationTest")

  override def afterAll(): Unit = {
    // Do not stop the SparkContext here to prevent conflicts between test suites
    // running in the same JVM. Spark will be automatically shut down when the Maven
    // process completes.
  }

  test("gross/fee/net cents should be converted to decimal amounts") {
    val schema = StructType(Seq(
      StructField("record_type", StringType),
      StructField("transaction_id", StringType),
      StructField("merchant_id", StringType),
      StructField("gross_value_cents", StringType),
      StructField("fee_cents", StringType),
      StructField("net_value_cents", StringType),
      StructField("settlement_date", StringType)
    ))

    val data = Seq(
      Row("02", "1234567890123456", "1234567890", "000000010000", "0000000300", "000000009700", "20240320")
    )

    val df = spark.createDataFrame(spark.sparkContext.parallelize(data), schema)

    import org.apache.spark.sql.functions._

    val result = df
      .withColumn("gross_amount", (col("gross_value_cents").cast("long") / 100).cast("decimal(15,2)"))
      .withColumn("fee_amount", (col("fee_cents").cast("long") / 100).cast("decimal(15,2)"))
      .withColumn("net_amount", (col("net_value_cents").cast("long") / 100).cast("decimal(15,2)"))

    val gross = result.select("gross_amount").as[java.math.BigDecimal](org.apache.spark.sql.Encoders.DECIMAL).first()
    val net = result.select("net_amount").as[java.math.BigDecimal](org.apache.spark.sql.Encoders.DECIMAL).first()

    assert(gross.compareTo(new java.math.BigDecimal("100.00")) == 0)
    assert(net.compareTo(new java.math.BigDecimal("97.00")) == 0)
  }

  test("settlement_date should be parsed from yyyyMMdd") {
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df = Seq("20240320").toDF("settlement_date")

    val result = df.withColumn("settlement_date_parsed",
      to_date(col("settlement_date"), "yyyyMMdd"))

    val parsed = result.select("settlement_date_parsed").as[java.sql.Date].first()
    assert(parsed.toString == "2024-03-20")
  }
}
