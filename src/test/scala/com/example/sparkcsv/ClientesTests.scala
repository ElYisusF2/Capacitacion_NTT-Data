package com.example.sparkcsv

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class ClientesTests extends AnyFunSuite {
  val spark = SparkSession.builder()
    .appName("Ejercicio 1 - Modularizado")
    .master(sys.props.getOrElse("spark.master", "local[*]"))
    .getOrCreate()

  spark.sparkContext.setLogLevel("ERROR")

  val basePath = "src/test/ficheros"
  val ruta1 = s"$basePath/clientes1.csv"
  val ruta2 = s"$basePath/clientes2.csv"

  val formato = "csv"
  val options = Map("delimiter" -> "|", "header" -> "true")
  val clientes1 = Utils.readFile(spark, ruta1, formato, options)
  val clientes2 = Utils.readFile(spark, ruta2, formato, options)
  val clientes3 = Clientes.unirClientes(clientes1, clientes2)
  val clientesTransformados = Clientes.transformarClientes(clientes3)

  test("Prueba 1 - Combinar dos DataFrames") {
    assert(clientes3.count() === 12)
  }

  test("Prueba 2 - Identificar las columnas que se desean en el output") {
    val columnasEsperadas = Set("idCliente", "nombreCliente", "edadCliente", "tipoCliente")

    assert(clientesTransformados.columns.toSet == columnasEsperadas)
  }

  test("Prueba 3 - Verificar que cambió Pepe -> Jose"){
    val nombresClientes = clientesTransformados.select("nombreCliente").collect().map(row => row.getString(0))

    assert(!nombresClientes.contains("Pepe"))
    assert(nombresClientes.contains("Jose"))
  }


  test("Prueba 4 - Identificar que se borró el duplicado"){
    assert(clientesTransformados.count() == 11)
  }
}