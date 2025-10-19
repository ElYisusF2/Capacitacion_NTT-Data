package com.example.sparkcsv

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class FacturasTests extends AnyFunSuite {
  val spark = SparkSession.builder()
    .appName("Ejercicio 1 - Modularizado")
    .master(sys.props.getOrElse("spark.master", "local[*]"))
    .getOrCreate()

  spark.sparkContext.setLogLevel("ERROR")

  val basePath = "src/test/ficheros"
  val ruta1 = s"$basePath/facturas1.json"
  val ruta2 = s"$basePath/facturas2.csv"
  val rutaClientes1 = s"$basePath/clientes1.csv"
  val rutaClientes2 = s"$basePath/clientes2.csv"
  val formato1 = "json"
  val formato2 = "csv"

  val facturas1 = Utils.readFile(spark, ruta1, formato1)
  val facturas2 = Utils.readFile(spark, ruta2, formato2)
  val facturasUnion = Facturas.unirFacturas(facturas1, facturas2)
  val facturasTransformadas = Facturas.transformarFacturas(facturasUnion)

  val clientes1 = Utils.readFile(spark, rutaClientes1, formato2, Map("delimiter" -> "|"))
  val clientes2 = Utils.readFile(spark, rutaClientes2, formato2, Map("delimiter" -> "|"))
  val clientesUnion = Clientes.unirClientes(clientes1, clientes2)
  val clientesTransformados = Clientes.transformarClientes(clientesUnion)
  

  val facturasClientes = Facturas.unirConClientes(facturasTransformadas, clientesTransformados)

  test("Prueba 1 - Combinar dos DataFrames") {
      assert(facturasUnion.count() === 34)
  }

  test("Prueba 2 - Agrega unicamente los dos tipos de importe solicitados") {
    val tipoImporteBarato = facturasTransformadas.select("tipoImporte").collect().map(row => row.getString(0))
    assert(tipoImporteBarato.contains("BARATO") | tipoImporteBarato.contains("CARO"))
  }

  test("Prueba 3 - Se crea tabla unida con clientes (inner) y contiene el numero de registros esperados") {
    assert(facturasClientes.count() === 28)
  }

  test("Prueba 4 - Se crea tabla unida con clientes (inner) y tiene la columna de la union") {
    assert(facturasClientes.columns.contains("edadCliente"))
  }

  test("Prueba 5 - Deben existir 2 registros sin cliente existente") {
    val sinClientes = Facturas.facturasSinCliente(facturasTransformadas, clientesTransformados)
    assert(sinClientes.count() === 2)
  }

    test("Prueba 6 - facturacionDiaria debe agregar correctamente") {
      val diaria = Facturas.facturacionDiaria(facturasClientes)
      val cantidadDeFechas = facturasClientes.select("fechaFactura").distinct.count()

      assert(cantidadDeFechas === diaria.count())
  }
}