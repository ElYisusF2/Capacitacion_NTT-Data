package com.example.sparkcsv

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite


class UtilsTests extends AnyFunSuite {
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

  test("Prueba 1 - Fichero no vacio") {
    val lectura = Utils.readFile(spark, ruta2, formato, options)
    assert(!lectura.isEmpty)
  }

  test("Prueba 2 - Fichero CSV con 6 registros") {
    val lectura = Utils.readFile(spark, ruta1, formato, options)

    assert(lectura.count() === 6)
  }

  test("Prueba 3 - Fichero CSV con 6 registros") {
    val lectura = Utils.readFile(spark, ruta2, formato, options)
    assert(lectura.count() === 6)
  }

  test("Prueba 4 - Fallo con fichero distinto a los solicitados") {
    assertThrows[Exception]{
      val lectura = Utils.readFile(spark, ruta2, "xml", options)
      lectura.count()
    }
  }

  test("Prueba 5 - Lanzar Exception para rutas que no existen") {
    assertThrows[Exception] {
      Utils.readFile(spark, "ruta/inexistente/fichero.csv", "csv", Map.empty)
    }
  }

  val rutaSalida1 = s"$basePath/output/clientes"
  val opcionesSalida = Map("delimiter" -> "|")

  test("Prueba 6 - Fallo con fichero distinto a los permitidos") {
    val lectura = Utils.readFile(spark, ruta2, formato, options)
    assertThrows[Exception]{
      val escritura = Utils.writeFile(lectura, rutaSalida1, "xml", opcionesSalida)
    }
  }

  test("Prueba 7 - Revisar que si escriba fichero") {
    val lecturaIn = Utils.readFile(spark, ruta2, formato, options)
    val escritura = Utils.writeFile(lecturaIn, rutaSalida1, formato, opcionesSalida)
    val lecturaOut = Utils.readFile(spark, rutaSalida1, formato, opcionesSalida)
    assert(lecturaOut.count() > 1)
  }
}
