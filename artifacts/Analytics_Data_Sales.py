# -*- coding: utf-8 -*-
"""
Análisis de ventas con PySpark sin UDF (funciones nativas)
✔ Compatible con Windows y PyCharm
✔ Lee CSVs grandes o pequeños
✔ Limpia, transforma, clasifica y grafica los datos
"""

# 🧱 Importar librerías necesarias
import os, sys  # Para interactuar con el sistema operativo y entorno
from pyspark.sql import SparkSession  # Crear la sesión principal de Spark
from pyspark.sql import functions as F  # Funciones nativas de Spark (sum, when, etc.)
from pyspark.sql.types import (  # Tipos de datos para el esquema
    StructType, StructField, StringType, IntegerType, DoubleType, DateType
)

# 🛠️ (Opcional) Configurar el entorno para asegurar que Spark use el mismo Python
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# Función principal
def main():
    # 🚀 Crear una SparkSession que actúa como motor de análisis
    spark = (
        SparkSession.builder
        .appName("ClaseBigDataPySpark_NoUDF")  # Nombre para identificar la sesión
        .master("local[*]")  # Usar todos los núcleos de CPU disponibles
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")  # Reducir la cantidad de mensajes en consola

    # 📁 Detectar qué archivo CSV usar: Big_VideoGames_Data_Analysis.csv o Small_VideoGames_Data_Analysis.csv
    big_csv = "Big_VideoGames_Data_Analysis.csv"
    small_csv = "Small_VideoGames_Data_Analysis.csv"

    if os.path.exists(big_csv):
        csv_path = big_csv
        print(f"Usando dataset grande: {csv_path}")
    elif os.path.exists(small_csv):
        csv_path = small_csv
        print(f"Usando dataset pequeño: {csv_path}")
    else:
        raise FileNotFoundError("❌ No se encontró 'Big_VideoGames_Data_Analysis.csv' ni 'Small_VideoGames_Data_Analysis.csv'")

    # 🧾 Definir el esquema manualmente para mayor velocidad y seguridad
    schema = StructType([
        StructField("img", StringType(), True),
        StructField("title", StringType(), True),
        StructField("console", StringType(), True),
        StructField("genre", StringType(), True),
        StructField("publisher", StringType(), True),
        StructField("developer", StringType(), True),
        StructField('critic_score', DoubleType(), True),
        StructField('total_sales', DoubleType(), True),
        StructField('na_sales', DoubleType(), True),
        StructField('jp_sales', DoubleType(), True),
        StructField('pal_sales', DoubleType(), True),
        StructField('other_sales', DoubleType(), True),
        StructField('release_date', DateType(), True),
        StructField('last_update', DateType(), True)
    ])

    # 📥 Leer el archivo CSV con encabezados y esquema definido
    df = spark.read.csv(csv_path, header=True, schema=schema)

    # 📌 Mostrar el esquema de columnas y los primeros registros
    print("\n=== Esquema del DataFrame ===")
    df.printSchema()

    print("\n=== Muestra inicial de los datos ===")
    df.show(20, truncate=False)

    # 🧹 Limpiar datos: quitar filas con nulos en columnas clave
    columnas_clave = ["img", "title", "console", "genre", "publisher", "developer", "critic_score", "total_sales",
                      "na_sales", "jp_sales", "pal_sales","other_sales","release_date","last_update"]
    df_clean = df.dropna(subset=columnas_clave)

    print("\n=== Muestra inicial de los datos con la limpieza ===")
    df.show(20, truncate=False)




    # 🛑 Cerrar sesión Spark
    spark.stop()
    print("\n✅ SparkSession finalizada.")


# ▶️ Ejecutar el programa principal
if __name__ == "__main__":
    main()