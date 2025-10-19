package com.example.sparkcsv

import org.apache.spark.sql.SparkSession

object Main {
  def main(args: Array[String]): Unit = {
    // Inicializamos la sesión de Spark
    val spark = SparkSession.builder()
      .appName("Ejercicio 1 - Modularizado")
      .master(sys.props.getOrElse("spark.master", "local[*]"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // Indicamos rutas de entrada y salida
    val inputPath = "src/main/resources/EjerciciosSpark1"
    val outputPath = s"$inputPath/output"

    // 1. Clientes
    val clientes1 = Utils.readFile(spark, s"$inputPath/clientes1.csv", "csv", Map("delimiter" -> "|"))
    val clientes2 = Utils.readFile(spark, s"$inputPath/clientes2.csv", "csv", Map("delimiter" -> "|"))

    val clientesUnion = Clientes.unirClientes(clientes1, clientes2)
    val clientesTransformados = Clientes.transformarClientes(clientesUnion)

    Utils.writeFile(clientesTransformados, s"$outputPath/clientesUnion", "csv", Map("delimiter" -> "|"))
    println("Llega a escribir clientes")

    // 2. Facturas
    val facturas1 = Utils.readFile(spark, s"$inputPath/facturas1.json", "json")
    val facturas2 = Utils.readFile(spark, s"$inputPath/facturas2.csv", "csv")

    val facturasUnion = Facturas.unirFacturas(facturas1, facturas2)
    val facturasTransformadas = Facturas.transformarFacturas(facturasUnion)

    // 3. Facturas con Clientes
    val facturasConClientes = Facturas.unirConClientes(facturasTransformadas, clientesTransformados)

    Utils.writeFile(facturasConClientes, s"$outputPath/facturasClientes", "csv", Map("delimiter" -> "|"))
    println("Llega a escribir facturas + clientes")

    // 4. Facturas sin Clientes
    val facturasSinCliente = Facturas.facturasSinCliente(facturasTransformadas, clientesTransformados)

    Utils.writeFile(facturasSinCliente, s"$outputPath/facturasSinClientes", "csv", Map("delimiter" -> "|"))
    println("Llega a escribir factura sin clientes")


    // 5. Facturación Diaria
    val facturacionDiaria = Facturas.facturacionDiaria(facturasConClientes)
    Utils.writeFile(facturacionDiaria, s"$outputPath/facturacionDiaria", "csv", Map("delimiter" -> "|"))
    println("Llega a escribir facturacion diaria")

    // 6. Facturación media por edad
    val facturacionMediaEdad = Facturas.facturacionMediaxEdad(facturasConClientes)
    Utils.writeFile(facturacionMediaEdad, s"$outputPath/facturacionMediaEdad", "csv", Map("delimiter" -> "|"))
    println("Llega a escribir facturacion media")

    spark.stop()
  }
}