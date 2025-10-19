package com.example.sparkcsv

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Main_EjemploSpark {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Leer CSV con Maven + Shade")
      .master(sys.props.getOrElse("spark.master", "local[*]"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    println("Hola mundo")
    val defaultCsv = Option(getClass.getClassLoader.getResource("datos.csv"))
      .map(_.getPath)
      .getOrElse("src/main/resources/datos.csv")

    val inputPath  = sys.props.getOrElse("input.path", defaultCsv)
    val outputPath = sys.props.getOrElse("output.path", "target/out_csv")

    val df: DataFrame = spark.read
      .format("csv")
      .option("header", true)
      .option("inferSchema", true)
      .load(inputPath)

    println("\n=== Schema ===")
    df.printSchema()

    println("\n=== Primeras filas ===")
    df.show(false)

    val df2 = df
      .withColumn("edad_mas_1", col("edad") + lit(1))
      .withColumn("nombre_upper", upper(col("nombre")))

    println("\n=== Transformaciones ===")
    df2.show(false)

    val agg = df.groupBy("ciudad").agg(avg(col("edad")).alias("edad_promedio"))
    println("\n=== Edad promedio por ciudad ===")
    agg.show(false)

    df2.coalesce(1)
      .write.mode("overwrite")
      .option("header", true)
      .csv(outputPath)

    println(s"\nDatos transformados escritos en: $outputPath")

    spark.stop()
  }
}
