package com.example.sparkcsv

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object Clientes {
  // Función para unir las 2 tablas de clientes
  def unirClientes(clientes1: DataFrame, clientes2: DataFrame): DataFrame = {
    clientes1.union(clientes2)
  }

  // Funcion para realizar transformaciones
  def transformarClientes(clientes: DataFrame): DataFrame = {
    clientes
      .withColumnRenamed("id", "idCliente")
      .withColumnRenamed("nombre", "nombreCliente")
      .withColumnRenamed("edad", "edadCliente")
      .withColumn("nombreCliente",
        when(col("nombreCliente") === "Pepe", "Jose")
          .otherwise(col("nombreCliente")))
      .withColumn("tipoCliente",
        when(col("edadCliente").cast("int") < 18, "MENOR DE EDAD")
          .when(col("edadCliente").cast("int") <= 65, "ADULTO")
          .otherwise("JUBILADO"))
      .dropDuplicates()
  }
}