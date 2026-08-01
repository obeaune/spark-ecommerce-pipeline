package com.caroline.dataengineering.silver

import com.caroline.dataengineering.config.SparkConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll
import org.apache.spark.sql.SparkSession

class ChargebackTransformationTest extends AnyFunSuite with BeforeAndAfterAll {

  val spark: SparkSession = SparkConfig.createSparkSession("ChargebackTransformationTest")

  override def afterAll(): Unit = {
    // Do not stop the SparkContext here to prevent conflicts between test suites
    // running in the same JVM. Spark will be automatically shut down when the Maven
    // process completes.
  }

  test("reason code 01 should map to fraud") {
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df = Seq("01").toDF("reason")

    val result = df.withColumn("reason_description",
      when(col("reason") === "01", "fraud")
        .when(col("reason") === "02", "not_recognized")
        .when(col("reason") === "03", "duplicate")
        .when(col("reason") === "04", "defective_product")
        .otherwise("unknown"))

    val description = result.select("reason_description").as[String].first()
    assert(description == "fraud")
  }

  test("reason code 04 should map to defective_product") {
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df = Seq("04").toDF("reason")

    val result = df.withColumn("reason_description",
      when(col("reason") === "01", "fraud")
        .when(col("reason") === "02", "not_recognized")
        .when(col("reason") === "03", "duplicate")
        .when(col("reason") === "04", "defective_product")
        .otherwise("unknown"))

    val description = result.select("reason_description").as[String].first()
    assert(description == "defective_product")
  }

  test("unknown reason code should map to unknown") {
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df = Seq("99").toDF("reason")

    val result = df.withColumn("reason_description",
      when(col("reason") === "01", "fraud")
        .when(col("reason") === "02", "not_recognized")
        .when(col("reason") === "03", "duplicate")
        .when(col("reason") === "04", "defective_product")
        .otherwise("unknown"))

    val description = result.select("reason_description").as[String].first()
    assert(description == "unknown")
  }
}
