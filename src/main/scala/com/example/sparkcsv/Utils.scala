package com.example.sparkcsv

import org.apache.spark.sql.{DataFrame, SparkSession}

object Utils {
  def readFile(spark: SparkSession, path: String, format: String, options: Map[String, String] = Map.empty): DataFrame = {
    val readFormatFile = format match {
      case "csv" =>
        spark
          .read
          .format(format)
          .option("header", options.getOrElse("header", "true"))
          .option("inferSchema", options.getOrElse("inferSchema", "true"))
          .option("delimiter", options.getOrElse("delimiter", ","))

      case "json" =>
        spark
          .read
          .format(format)
          .option("multiLine", options.getOrElse("multiLine", "true"))
          .option("inferSchema", options.getOrElse("inferSchema", "true"))

      case "parquet" =>
        spark
          .read
          .format(format)

      case _ =>
        // Manejo de error por si el archivo es de otro tipo
        throw new Exception(s"Formato '$format' no es válido, revisar y volver a intentar")
    }

    readFormatFile.load(path)
  }


  def writeFile(df: DataFrame, path: String, format: String, options: Map[String, String] = Map.empty): Unit = {
    val dataWriter = format match {
      case "csv" =>
        df.write
          .mode("overwrite")
          .format(format)
          .option("header", options.getOrElse("header", "true"))
          .option("delimiter", options.getOrElse("delimiter", ","))

      case "json" | "avro" | "parquet" =>
        df.write
          .mode("overwrite")
          .format(format)

      case _ =>
        // Manejo de error por si el archivo es de otro tipo
        throw new Exception(s"Formato '$format' no es válido, revisar y volver a intentar")
    }
    dataWriter.save(path)

  }
}