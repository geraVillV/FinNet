# FinNet

FinNet es un proyecto universitario de la asignatura Fuentes de Datos, desarrollado por dos estudiantes para explorar datos financieros y mercados predictivos de forma reproducible.

## Objetivo de investigación

La idea original es estudiar redes dinámicas de correlación de acciones estadounidenses y explorar si las probabilidades históricas de Polymarket aportan información para identificar cambios posteriores en el riesgo del mercado. El acceso a datos de acciones compatibles con una demostración pública y sin costo sigue en evaluación.

Como alternativa, se está explorando un alcance centrado en las relaciones entre contratos macroeconómicos de Polymarket. Este posible cambio de enfoque está pendiente de acuerdo del equipo y validación académica. Una red de mercados predictivos no es una red de riesgo accionario.

## Estado actual

El proyecto cuenta con componentes observacionales para mercados binarios de Polymarket, persistencia PostgreSQL y una proyección temporal Redis. La configuración Docker permite ejecutar una prueba acotada; el monitor continuo y la interfaz web están pendientes.

Para configurar y ejecutar la infraestructura, consultar [docs/docker.md](docs/docker.md).

## Principios

- Usar accesos gratuitos y verificar las condiciones de uso, visualización y publicación de cada fuente.
- Mantener los análisis reproducibles y documentar su cobertura, calidad y limitaciones.
- Tratar las correlaciones como asociaciones, no como evidencia de causalidad.
- Evitar la filtración temporal de datos y separar cronológicamente entrenamiento y prueba cuando corresponda.
- Respetar la identidad y vigencia de cada contrato de Polymarket; no unir contratos diferentes como si fueran una sola serie continua.
- No asumir capacidad predictiva, rentabilidad ni evidencia de uso de información privilegiada sin validación.
- No ejecutar operaciones financieras reales.

## Desarrollo previsto

El alcance, las fuentes y la arquitectura todavía no están definidos. Se espera construir una demostración explicable con datos reales cuando sean viables, documentación completa y ejecución sencilla mediante Docker y Docker Compose. Las instrucciones de instalación y ejecución se añadirán cuando exista una implementación funcional.

## Licencia

El código del proyecto se distribuye bajo la [licencia MIT](LICENSE). Los datos de terceros están sujetos a sus propias condiciones y no quedan automáticamente cubiertos por la licencia del código.
