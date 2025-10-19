package com.example.sparkcsv

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object Facturas {
  // Funcion para unir 2 tablas de facturas
  def unirFacturas(facturas1: DataFrame, facturas2: DataFrame): DataFrame = {
    facturas1.select("id", "fecha", "cliente", "importe")
      .union(facturas2)
  }

  // Funcion para transformar la tabla de facturas
  def transformarFacturas(facturas: DataFrame): DataFrame = {
    facturas
      .withColumnRenamed("id", "idFactura")
      .withColumnRenamed("fecha", "fechaFactura")
      .withColumnRenamed("cliente", "idCliente")
      .withColumnRenamed("importe", "importeFactura")
      .withColumn("importeFactura", col("importeFactura").cast("int"))
      .withColumn("tipoImporte",
        when(col("importeFactura") < 20, "BARATO")
          .otherwise("CARO"))
      .filter(col("importeFactura").isNotNull)
      .dropDuplicates()
  }

  // Funcion para unir con clientes
  def unirConClientes(dfFacturas: DataFrame, dfClientes: DataFrame): DataFrame = {
    dfFacturas.join(dfClientes.select("idCliente", "edadCliente"), Seq("idCliente"), "inner")
  }

  // Función para facturas sin cliente
  def facturasSinCliente(dfFacturas: DataFrame, dfClientes: DataFrame): DataFrame = {
    dfFacturas.join(dfClientes.select("idCliente"), Seq("idCliente"), "left_anti")
      .select("idFactura", "idCliente")
  }

  // Función para facturacion diaria
  def facturacionDiaria(facturasClientesDF: DataFrame): DataFrame = {
    facturasClientesDF.groupBy("fechaFactura")
      .agg(sum("importeFactura").alias("facturacionTotal"))
  }

  // Función para media por edad
  def facturacionMediaxEdad(facturasClientesDF: DataFrame): DataFrame = {
    facturasClientesDF.groupBy("edadCliente")
      .agg(avg("importeFactura").alias("importeMedio"))
  }
}