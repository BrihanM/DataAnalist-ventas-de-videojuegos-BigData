**Portada**

•	**Título del proyecto:** Análisis Estratégico del Mercado de Videojuegos con PySpark

•	**Integrante:** Brayan Marín Marulanda

•	**Curso:** Big Data

•	**Fecha:** 27 de Agosto 2025

**Introducción**

Este proyecto realiza un análisis exhaustivo sobre un conjunto de datos históricos de ventas de videojuegos. El propósito principal es aplicar técnicas de procesamiento de Big Data utilizando Python y la librería PySpark para extraer información valiosa que permita entender las dinámicas del mercado. A través de la limpieza, transformación y agregación de datos, se buscará responder a preguntas estratégicas sobre preferencias regionales, cuota de mercado de las editoras, ciclos de vida de las consolas y potencial de remasterización de franquicias clásicas.

**Planteamiento del Problema**

La industria de los videojuegos es un mercado global y altamente competitivo. Para que una empresa (como una desarrolladora o editora) tome decisiones estratégicas informadas, necesita entender las dinámicas del mercado a profundidad. Actualmente, se cuenta con un gran volumen de datos de ventas, pero no se tiene una visión clara sobre las preferencias de los consumidores por región, el posicionamiento de las editoras, el rendimiento histórico de las consolas o cómo identificar franquicias con potencial para ser revitalizadas. La falta de este análisis impide optimizar las estrategias de marketing, inversión y desarrollo de nuevos títulos.

**Objetivos**

•	**Objetivo General:** Analizar el comportamiento histórico del mercado de videojuegos para identificar patrones de consumo y oportunidades de negocio a nivel regional y global.
•	**Objetivos Específicos:**
1.	Determinar los géneros de videojuegos más populares en Norteamérica, Japón, Europa y otras regiones.
2.	Identificar las editoras con mayor participación en el mercado de cada región.
3.	Analizar el ciclo de vida y el rendimiento en ventas de las diferentes consolas.
4.	Establecer un criterio para identificar franquicias exitosas en consolas antiguas que podrían ser candidatas a una remasterización.

**Dataset**

•	**Archivo usado:** Big_VideoGames_Data_Analysis.csv o Small_VideoGames_Data_Analysis.csv.

•	**Descripción:** El dataset contiene un registro detallado de las ventas de videojuegos a nivel mundial, desglosado por regiones. Incluye información sobre el título del juego, la plataforma, el género, la editora, las ventas y las puntuaciones de la crítica.

•**Columnas Principales:**
  
  o	**title:** Nombre del videojuego.
  
  o	**console:** Plataforma para la que fue lanzado.
  
  o	**genre:** Género del videojuego.
  
  o	**publisher:** Empresa que publicó el juego.
  
  o	**critic_score:** Puntuación media de la crítica especializada.
  
  o	**total_sales, na_sales, jp_sales, pal_sales:** Ventas en millones de USD (globales y por región).
  
  o	**release_date:** Fecha de lanzamiento del juego.

**Metodología (Código PySpark Completo)**

El análisis se realizó en Python utilizando **PySpark, pandas y matplotlib**. El siguiente script contiene el proceso completo, desde la carga y limpieza de los datos hasta la generación de las consultas y visualizaciones finales.

-	Importar las librerías necesarias y creación e inicio de una sesión de spark
<img width="791" height="561" alt="1" src="https://github.com/user-attachments/assets/d7e604e9-98fa-4ab2-97c1-43eb5d6fc8d3" />

-	Configuración para importar el data-ser grande o pequeño
 <img width="1096" height="270" alt="2" src="https://github.com/user-attachments/assets/1abad8d7-3826-4354-8fbe-599bcff96c98" />

-	Estructura del data-set definidos para mejor uso
 <img width="670" height="597" alt="3" src="https://github.com/user-attachments/assets/1a9bca23-9fed-45ca-bfcc-00c5fdf1d225" />

-	Filtrado de datos para eliminar los que están con campos “null” en las columnas clave
 <img width="1000" height="166" alt="4" src="https://github.com/user-attachments/assets/5af8e882-714b-4cff-a31f-367964be8573" />

-	Consulta 1
 <img width="719" height="378" alt="Consulta 1" src="https://github.com/user-attachments/assets/30b8b37d-bdf5-4700-a52f-615165e8bb0b" />

-	Consulta 2
<img width="782" height="599" alt="Consulta 2" src="https://github.com/user-attachments/assets/863fddd5-bd35-406a-85ed-de456a6485b4" />

-	Consulta 3
 <img width="792" height="333" alt="Consulta 3" src="https://github.com/user-attachments/assets/adab7f30-74c3-4384-b631-6dbcc78216bb" />

-	Consulta 4
 <img width="870" height="578" alt="Consulta 4" src="https://github.com/user-attachments/assets/1b18a882-bf7b-4ce1-947b-3774fa95adda" />

**Resultados Iniciales**

A continuación, se presentan los hallazgos clave de cada consulta.

•	1. **Géneros por Región:** El análisis de géneros revela claras diferencias en las preferencias de los mercados. Mientras que el género de Shooter es el líder indiscutible en ventas en Norteamérica y Europa, el género de Rol (RPG) muestra una popularidad significativamente mayor en Japón, superando a todos los demás.
 
 <img width="636" height="328" alt="C1" src="https://github.com/user-attachments/assets/e86589b1-fe15-49b1-84d1-69d28266657c" />
 <img width="1192" height="706" alt="G1" src="https://github.com/user-attachments/assets/341c56dd-a733-4987-b52e-86def10b8c3e" />

•	2. **Cuota de Mercado de Editoras:** Los gráficos de pastel muestran que editoras como Nintendo tienen un dominio abrumador en Japón, mientras que el mercado occidental (Norteamérica y Europa) es más competitivo, con gigantes como Electronic Arts, Activision y Take-Two Interactive luchando por las primeras posiciones.
 
 <img width="482" height="532" alt="C2" src="https://github.com/user-attachments/assets/144d7cf1-a56b-4371-9913-bac98d881234" />
 <img width="428" height="248" alt="C2 2" src="https://github.com/user-attachments/assets/62073874-8972-4a2a-ad4a-9ad3c69c1969" />
 <img width="1360" height="376" alt="G2" src="https://github.com/user-attachments/assets/962445d7-e114-4a6c-95fc-0617b0c460ac" />

•	3. **Evolución de Ventas por Consola:** El gráfico de líneas ilustra las "guerras de consolas" a lo largo del tiempo. Se pueden observar claramente los picos de ventas de plataformas legendarias como la PlayStation 2, la Wii y la Xbox 360, así como sus ciclos de vida hasta ser reemplazadas por nuevas generaciones.
 
 <img width="589" height="548" alt="C3" src="https://github.com/user-attachments/assets/958c72dc-d259-4ae3-9022-039e5e62ce56" />
 <img width="1356" height="669" alt="G3" src="https://github.com/user-attachments/assets/b85da47a-0ccf-4677-8434-881bc7394c84" />

•	4. **Candidatos a Remasterización:** La consulta final generó una lista de juegos clásicos altamente valorados y con un gran éxito comercial en plataformas antiguas. Títulos lanzados en consolas como la PlayStation 2, que obtuvieron puntuaciones sobresalientes, se perfilan como candidatos ideales para una remasterización, apelando a la nostalgia y garantizando un alto estándar de calidad.
 
 <img width="706" height="375" alt="C4" src="https://github.com/user-attachments/assets/942a26ab-a8ff-4182-a7e0-29054d151458" />
 <img width="1338" height="678" alt="G4" src="https://github.com/user-attachments/assets/1f183fc5-f76f-4dd4-af12-8f22820d1ec7" />

**Conclusiones Parciales**

El análisis de los datos de ventas de videojuegos ha revelado patrones de consumo bien definidos y diferenciados por región. Se ha podido constatar que las preferencias de géneros varían considerablemente, lo que sugiere que las estrategias de marketing y distribución deben ser adaptadas geográficamente.
Asimismo, la identificación de las editoras dominantes en cada mercado y el análisis del ciclo de vida de las consolas ofrecen una visión clara del panorama competitivo histórico. Finalmente, el modelo para identificar candidatos a remasterización proporciona una herramienta estratégica basada en datos que podría guiar futuras decisiones de inversión en desarrollo.

**Link del data-set:** https://www.kaggle.com/datasets/asaniczka/video-game-sales-2024/data

