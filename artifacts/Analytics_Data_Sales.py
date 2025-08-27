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
        .appName("AnalisisVideojuegos")  # Nombre para identificar la sesión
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
    df.show(10, truncate=False)

    # 🧹 Limpiar datos: quitar filas con nulos en columnas clave
    columnas_clave = ["img", "title", "console", "genre", "publisher", "developer", "critic_score", "total_sales",
                      "na_sales", "jp_sales", "pal_sales","other_sales","release_date"]
    df_clean = df.dropna(subset=columnas_clave)

    print("\n=== Muestra inicial de los datos con la limpieza ===")
    df_clean.show(10, truncate=False)

    # 🧠 CONSULTA 1: ¿Cuáles son los principales géneros de juegos por región?
    print("\n=== CONSULTA 1: GÉNEROS MÁS VENDIDOS POR REGIÓN ===")

    generos_por_region = (
        df_clean.groupBy("genre")
        .agg(
            F.round(F.sum("na_sales"), 2).alias("Ventas_NA"),
            F.round(F.sum("jp_sales"), 2).alias("Ventas_JP"),
            F.round(F.sum("pal_sales"), 2).alias("Ventas_PAL"),
            F.round(F.sum("other_sales"), 2).alias("Ventas_Otras"),
            F.round(F.sum("total_sales"), 2).alias("Ventas_Totales")
        )
        .orderBy(F.desc("Ventas_Totales"))
    )

    # Mostramos los 10 géneros más importantes
    generos_por_region.show(10)
    # 📊 VISUALIZACIÓN 1: Gráfico de barras apiladas para géneros por región
    print("\nGenerando gráfico para la Consulta 1...")
    try:
        import matplotlib.pyplot as plt
        import pandas as pd

        # Convertir el DataFrame de Spark a un DataFrame de Pandas
        generos_pd = generos_por_region.limit(10).toPandas()

        # Preparar los datos para el gráfico
        generos = generos_pd["genre"]
        ventas_na = generos_pd["Ventas_NA"]
        ventas_jp = generos_pd["Ventas_JP"]
        ventas_pal = generos_pd["Ventas_PAL"]
        ventas_otras = generos_pd["Ventas_Otras"]

        # Crear el gráfico
        fig, ax = plt.subplots(figsize=(12, 8))

        # Apilar las barras para cada región
        ax.bar(generos, ventas_na, label="Norteamérica")
        ax.bar(generos, ventas_jp, label="Japón", bottom=ventas_na)
        ax.bar(generos, ventas_pal, label="Europa (PAL)", bottom=ventas_na + ventas_jp)
        ax.bar(generos, ventas_otras, label="Otras", bottom=ventas_na + ventas_jp + ventas_pal)

        # Añadir detalles al gráfico
        ax.set_title("Top 10 Géneros de Videojuegos por Ventas Regionales (en millones)", fontsize=16)
        ax.set_ylabel("Ventas Totales (en millones de USD)", fontsize=12)
        ax.set_xlabel("Género", fontsize=12)
        plt.xticks(rotation=45, ha="right")  # Rotar etiquetas para que no se solapen
        ax.legend()
        plt.tight_layout()  # Ajustar para que todo quepa bien

        # Mostrar el gráfico
        plt.show()

    except ImportError:
        print("Por favor, instala matplotlib: pip install matplotlib pandas")

    # 🧠 CONSULTA 2: ¿Qué editoras tienen la mayor cuota de mercado regional?
    print("\n=== CONSULTA 2: EDITORAS CON MAYORES VENTAS POR REGIÓN ===")

    # Calculamos las ventas totales por editora en cada región
    editoras_por_region = (
        df_clean.groupBy("publisher")
        .agg(
            F.round(F.sum("na_sales"), 2).alias("Ventas_NA"),
            F.round(F.sum("jp_sales"), 2).alias("Ventas_JP"),
            F.round(F.sum("pal_sales"), 2).alias("Ventas_PAL")
        )
    )

    # Mostramos las 5 principales para Norteamérica como ejemplo
    print("\n--- Top 5 Editoras en Norteamérica ---")
    editoras_por_region.orderBy(F.desc("Ventas_NA")).show(5)

    # Mostramos las 5 principales para Japón
    print("\n--- Top 5 Editoras en Japón ---")
    editoras_por_region.orderBy(F.desc("Ventas_JP")).show(5)

    # Mostramos las 5 principales para Europa
    print("\n--- Top 5 Editoras en Europa (PAL) ---")
    editoras_por_region.orderBy(F.desc("Ventas_PAL")).show(5)

    # 📊 VISUALIZACIÓN 2: Gráficos de pastel para cuota de mercado por región
    print("\nGenerando gráficos para la Consulta 2...")
    try:
        # Norteamérica
        top_na_pd = editoras_por_region.orderBy(F.desc("Ventas_NA")).limit(5).toPandas()
        plt.figure(figsize=(12, 6))
        plt.subplot(1, 3, 1)  # 1 fila, 3 columnas, 1er gráfico
        plt.pie(top_na_pd["Ventas_NA"], labels=top_na_pd["publisher"], autopct='%1.1f%%', startangle=90)
        plt.title("Cuota de Mercado en Norteamérica (Top 5)")

        # Japón
        top_jp_pd = editoras_por_region.orderBy(F.desc("Ventas_JP")).limit(5).toPandas()
        plt.subplot(1, 3, 2)  # 1 fila, 3 columnas, 2do gráfico
        plt.pie(top_jp_pd["Ventas_JP"], labels=top_jp_pd["publisher"], autopct='%1.1f%%', startangle=90)
        plt.title("Cuota de Mercado en Japón (Top 5)")

        # Europa (PAL)
        top_pal_pd = editoras_por_region.orderBy(F.desc("Ventas_PAL")).limit(5).toPandas()
        plt.subplot(1, 3, 3)  # 1 fila, 3 columnas, 3er gráfico
        plt.pie(top_pal_pd["Ventas_PAL"], labels=top_pal_pd["publisher"], autopct='%1.1f%%', startangle=90)
        plt.title("Cuota de Mercado en Europa (PAL) (Top 5)")

        plt.tight_layout()
        plt.show()

    except ImportError:
        print("Por favor, instala matplotlib y pandas si no lo has hecho.")

    # 🧠 CONSULTA 3: ¿Qué plataformas han generado más ingresos a lo largo del tiempo?
    print("\n=== CONSULTA 3: VENTAS TOTALES POR PLATAFORMA A LO LARGO DEL TIEMPO ===")

    # Extraemos el año de la fecha de lanzamiento y lo agregamos como una nueva columna
    df_con_anio = df_clean.withColumn("year", F.year(F.col("release_date")))

    # Agrupamos por consola y año, sumando las ventas totales
    ventas_por_consola_anio = (
        df_con_anio.groupBy("console", "year")
        .agg(F.round(F.sum("total_sales"), 2).alias("Ventas_Anuales"))
        .orderBy("year", "console")
    )

    # Mostramos una parte de los resultados para ver el formato
    ventas_por_consola_anio.show(20)

    # 📊 VISUALIZACIÓN 3: Gráfico de líneas de ventas de consolas a lo largo del tiempo
    print("\nGenerando gráfico para la Consulta 3...")
    try:
        # Primero, identificamos las consolas con mayores ventas totales
        top_consolas_df = (
            df_clean.groupBy("console")
            .agg(F.sum("total_sales").alias("Total"))
            .orderBy(F.desc("Total"))
            .limit(8)  # Nos quedamos con las 8 consolas más vendidas
        )

        # Convertimos la columna a una lista de Python de una forma más segura
        top_consolas_list = [row['console'] for row in top_consolas_df.select("console").collect()]

        # Convertimos los datos de ventas anuales a Pandas, filtrando solo por las consolas top
        ventas_pd = ventas_por_consola_anio.filter(F.col("console").isin(top_consolas_list)).toPandas()

        # Preparamos el gráfico
        plt.figure(figsize=(15, 8))

        # Creamos una línea para cada una de las consolas top
        for consola in top_consolas_list:
            consola_df = ventas_pd[ventas_pd["console"] == consola]
            plt.plot(consola_df["year"], consola_df["Ventas_Anuales"], marker='o', linestyle='-', label=consola)

        # Añadimos detalles al gráfico
        plt.title("Evolución de Ventas Anuales de las Principales Consolas", fontsize=16)
        plt.xlabel("Año de Lanzamiento", fontsize=12)
        plt.ylabel("Ventas Anuales (en millones de USD)", fontsize=12)
        plt.legend()
        plt.grid(True)
        plt.tight_layout()
        plt.show()

    except ImportError:
        print("Por favor, instala matplotlib y pandas si no lo has hecho.")
    except Exception as e:
        print(f"Ocurrió un error al generar el gráfico: {e}")
        print(
            "Este error puede ser por una incompatibilidad de versiones. Se recomienda usar Python 3.10 o 3.11 con PySpark.")

    # 🧠 CONSULTA 4: ¿Existen franquicias con potencial de remasterización?
    print("\n=== CONSULTA 4: IDENTIFICANDO JUEGOS CLÁSICOS CON POTENCIAL DE REMASTERIZACIÓN ===")

    # Extraemos el año si no lo hemos hecho antes
    if "year" not in df_clean.columns:
        df_con_anio = df_clean.withColumn("year", F.year(F.col("release_date")))
    else:
        df_con_anio = df_clean  # Si ya existe la columna del análisis anterior

    # Definimos nuestros criterios para un "clásico con potencial"
    # - Puntuación de la crítica superior a 85
    # - Ventas totales superiores a 10 millones
    # - Lanzado antes del año 2012
    candidatos_remaster = (
        df_con_anio.filter(
            (F.col("critic_score") > 8.5) &
            (F.col("total_sales") > 10) &
            (F.col("year") < 2015)
        )
        .select("title", "console", "publisher", "year", "critic_score", "total_sales")
        .orderBy(F.desc("critic_score"), F.desc("total_sales"))
    )

    # Mostramos los 15 mejores candidatos. No usamos gráfico, una tabla es más clara aquí.
    print("--- Top 10 Candidatos para Remasterización (Basado en Crítica y Ventas) ---")
    candidatos_remaster.show(10, truncate=False)
    # 📊 VISUALIZACIÓN 4: Gráfico de barras para los mejores candidatos a remasterización (VERSIÓN FINAL)
    print("\nGenerando gráfico para la Consulta 4...")
    try:
        # Convertimos el DataFrame de Spark a Pandas
        candidatos_pd = candidatos_remaster.limit(10).toPandas()

        # --- LÍNEA NUEVA: Creamos una etiqueta única combinando título y consola ---
        candidatos_pd['etiqueta_unica'] = candidatos_pd['title'] + ' (' + candidatos_pd['console'] + ')'

        # Creamos la figura y los ejes para el gráfico
        plt.figure(figsize=(12, 10))

        # Ordenamos los valores para que el más alto aparezca arriba
        candidatos_pd = candidatos_pd.sort_values('critic_score')

        # Creamos el gráfico de barras horizontales usando la nueva etiqueta única
        plt.barh(candidatos_pd['etiqueta_unica'], candidatos_pd['critic_score'], color='skyblue')

        # Añadimos detalles
        plt.xlabel('Puntuación de la Crítica', fontsize=12)
        plt.ylabel('Título del Videojuego (Plataforma)', fontsize=12)
        plt.title('Top 10 Candidatos para Remasterización por Puntuación', fontsize=16)

        # Añadimos el valor de la puntuación en cada barra para mayor claridad
        for index, value in enumerate(candidatos_pd['critic_score']):
            plt.text(value, index, f' {str(value)}')

        plt.tight_layout()
        plt.show()

    except ImportError:
        print("Por favor, instala matplotlib y pandas si no lo has hecho.")

    # 🛑 Cerrar sesión Spark
    spark.stop()
    print("\n✅ SparkSession finalizada.")


# ▶️ Ejecutar el programa principal
if __name__ == "__main__":
    main()