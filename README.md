# FinNet

FinNet es un proyecto de investigación observacional para detectar y monitorear posibles discrepancias de arbitraje en mercados predictivos binarios de Polymarket. Utiliza datos públicos y no coloca órdenes ni ejecuta operaciones.

## Descripción general

Las participaciones complementarias YES y NO de un mismo mercado binario pueden cotizar ocasionalmente a un precio de compra combinado inferior a su pago teórico. Una diferencia de precios visible no demuestra por sí sola un beneficio realizable: también importan la profundidad disponible, el tamaño de la orden, las comisiones, otros costos, la vigencia de los datos y el riesgo de ejecución. FinNet registra evaluaciones y episodios de señales observadas para estudiar estas condiciones sin operar.

## Preguntas de investigación

- ¿Con qué frecuencia se observan señales positivas, considerando la cobertura de las evaluaciones válidas?
- ¿Durante cuánto tiempo aparecen señales en observaciones sucesivas y cómo afectan los huecos de datos a los episodios?
- ¿Siguen siendo económicamente plausibles las señales observadas después de considerar la profundidad disponible, las restricciones de orden, las comisiones y los costos conocidos?

Estas son preguntas de investigación, no afirmaciones de que se haya encontrado o pueda ejecutarse arbitraje rentable.

## Funcionalidades

- Descubrimiento y validación de metadatos de mercados binarios mediante Gamma y CLOB REST, y suscripción a los libros YES y NO mediante CLOB WebSocket.
- Seguimiento de snapshots y actualizaciones de libros, invalidación ante desconexión y solicitud de snapshots nuevos tras la reconexión.
- Evaluación de asks y profundidad para tamaños definidos, utilizando aritmética decimal, restricciones del mercado, comisiones estimadas y costos conocidos.
- Programación de evaluaciones, agrupación de observaciones positivas en episodios y cálculo de resúmenes de monitoreo y cobertura.
- Persistencia de evaluaciones, episodios y resúmenes en PostgreSQL y publicación opcional en Redis de una proyección con caducidad, después de confirmar las escrituras durables.
- Ejecución de un experimento de integración observacional acotado mediante Docker Compose.

## Arquitectura

```mermaid
flowchart LR
    Gamma[Gamma API] --> Metadata[Metadatos del mercado]
    REST[CLOB REST] --> Metadata
    WS[CLOB WebSocket] --> Tracker[Order Book Tracker]
    Tracker --> Books[Libros de ordenes YES y NO]
    Metadata --> Detector[Detector binario]
    Books --> Detector
    Detector --> Monitor[Monitor periodico y episodios]
    Monitor --> Durable[Coordinador DurableMonitor]
    Durable -->|1. Confirma escrituras| PG[(Historial PostgreSQL)]
    Durable -->|2. Publica tras confirmar| Redis[(Proyeccion temporal Redis)]
```

El diagrama muestra los componentes implementados y su flujo de datos, no un servicio continuo desplegado. La publicación en Redis sigue a la confirmación en PostgreSQL; los lectores de oportunidades vigentes también validan el estado durable. El dashboard y la integración de la aplicación continua siguen pendientes.

## Tecnologías

Python, FastAPI, Uvicorn, APIs públicas Gamma y CLOB de Polymarket, WebSocket, PostgreSQL 17, Redis 7, Docker y Docker Compose. Los cálculos monetarios utilizan `Decimal` de Python; PostgreSQL almacena el historial durable y Redis conserva estado temporal reconstruible.

## Servicios en Docker Compose

- `postgres`: PostgreSQL 17 para historial durable de evaluaciones, episodios y resúmenes.
- `redis`: Redis 7 para proyección temporal del estado en vivo.
- `collector`: servicio continuo en Python que descubre mercados binarios, escucha libros por WebSocket, evalúa señales y persiste en PostgreSQL/Redis.
- `web`: dashboard web en FastAPI (`http://localhost:8000`) con vista **Monitor en vivo** (Redis) e **Historial** (PostgreSQL).
- `finnet` (perfil `experiment`): ejecución acotada de ~20 segundos para pruebas rápidas.

## Primeros pasos

Requisitos: Docker Engine, Docker Compose, OpenSSL y acceso a internet. No requiere credenciales de trading.

1. Crear fuera del repositorio un archivo privado con una contraseña PostgreSQL generada localmente y legible únicamente por su propietario. No reutilizar la contraseña de otro servicio. Por ejemplo, en un sistema Unix:

   ```sh
   umask 077
   secret_file="$(mktemp "$HOME/.finnet-postgres.XXXXXXXX")"
   openssl rand -hex 32 > "$secret_file"
   printf 'Archivo de contraseña: %s\n' "$secret_file"
   ```

   Guarda la ruta mostrada: la contraseña permanece en el archivo y no se imprime en pantalla.
2. Copiar la plantilla de configuración y editar `.env` para que `FINNET_DB_PASSWORD_FILE` contenga la ruta absoluta a ese archivo. No colocar la contraseña en `.env`.

   ```sh
   cp .env.example .env
   ```

3. Iniciar el stack completo (PostgreSQL, Redis, recolector y dashboard web):

   ```sh
   docker compose up --build
   ```

   Una vez arriba, abrir el dashboard en `http://localhost:8000`.

   Si solo se desea correr el experimento acotado de 20 segundos:

   ```sh
   docker compose up -d --wait postgres redis
   docker compose --profile experiment run --rm finnet
   ```

4. Consultar o detener los servicios:

   ```sh
   docker compose ps
   docker compose logs -f collector web
   docker compose down
   ```

El experimento inicializa el esquema PostgreSQL, observa un mercado público durante aproximadamente 20 segundos y termina. Requiere acceso a las APIs y un mercado elegible; no encontrarlo no demuestra por sí solo una falla de infraestructura. Los datos PostgreSQL permanecen en un volumen de Docker después de detener los servicios. Consulta la [guía de Docker](docs/docker.md) para el manejo de secretos, reinicio y limitaciones de almacenamiento.

## Cómo funciona

1. **Descubrimiento y validación:** identifica los tokens YES y NO complementarios de un mercado binario y contrasta sus metadatos con CLOB.
2. **Seguimiento y evaluación:** mantiene ambos libros, comprueba el estado de conexión, los timestamps, la vigencia y la profundidad, y estima costos de compra y comisiones para cada tamaño configurado. Cuando faltan datos indispensables, la evaluación se clasifica como inválida. Si únicamente se desconocen costos adicionales, puede conservarse una señal candidata, pero no se puede determinar el beneficio neto.
3. **Monitoreo:** evalúa a intervalos programados y agrupa observaciones positivas válidas en episodios. Las desconexiones y los datos faltantes pueden cerrar un episodio sin implicar que la señal económica haya terminado.
4. **Almacenamiento:** confirma evaluaciones y cambios de episodios en PostgreSQL y después puede actualizar Redis. Los resúmenes describen ventanas de observación y su cobertura; Redis es una proyección temporal, no la fuente histórica de referencia.

Una señal positiva se basa en un margen estimado después de comisiones y un umbral configurado. Si se desconocen los costos adicionales, un margen positivo es un candidato, no un beneficio neto estimado ni una garantía de ejecución.

## Modelo de datos

El [contrato de datos](docs/data-contract.md) es un **candidato versión 1.0**, pendiente de revisión conjunta, no una interfaz definitiva. Sus registros principales son:

- **MarketEvaluation:** una evaluación completada para un mercado y tamaño, con identidad, timestamps, validez, clasificación y estimaciones disponibles de costos y márgenes.
- **OpportunityEpisode:** conjunto de observaciones positivas válidas para un mercado, estrategia, tamaño y configuración. El tiempo entre la primera y la última observación positiva no demuestra una duración ininterrumpida de la oportunidad.
- **MonitoringSummary:** conteos de evaluaciones esperadas, completadas, válidas y positivas, y de episodios iniciados para una ventana. La cobertura es el cociente entre evaluaciones válidas e intentos esperados cuando se conoce el denominador; de otro modo, es desconocida.

## Estado del proyecto

Los componentes implementados incluyen sondas de datos de mercado, el rastreador de libros, el detector binario, el monitoreo periódico y los episodios, la persistencia PostgreSQL, la proyección Redis y la infraestructura Docker. El experimento de Compose integra estos componentes durante un período de observación limitado.

El monitor continuo definitivo, la supervisión y la tolerancia a fallos de la aplicación, el dashboard y su integración siguen pendientes. La detección para mercados multirresultado no está implementada.

## Limitaciones conocidas

- El detector actual admite mercados binarios v1. Los precios y la profundidad pueden cambiar antes de ejecutar una orden; no se demuestra ejecución ni rentabilidad realizada.
- La vigencia de los libros, las comprobaciones de timestamps y la reconexión no prueban que no se hayan perdido mensajes silenciosamente ni que ambas patas puedan ejecutarse conjuntamente. Las comisiones se estiman sin redondeo por ejecución y otros costos pueden ser desconocidos.
- La cobertura puede ser parcial o desconocida. Cero señales observadas en evaluaciones válidas no implica ausencia de señales durante períodos sin observación; la duración de los episodios está limitada por las observaciones.
- PostgreSQL y Redis no comparten una transacción. Durante una partición, Redis puede mostrar temporalmente un estado anterior hasta su expiración o invalidación; los consumidores deben comprobar la salud y el estado durable. Los datos de Redis son efímeros.
- Los lotes no confirmados que solo están en memoria pueden perderse si el proceso termina. La recuperación requiere reconciliación o reconocimiento explícito de la pérdida; no se garantiza entrega exactamente una vez ni recuperación continua automática.
- El historial PostgreSQL no tiene una política de retención automática. Las imágenes y dependencias no están fijadas mediante digests o un archivo de bloqueo. El acceso, la visualización y la publicación de datos están sujetos a las condiciones de terceros.

## Documentación

- [Configuración y ejecución con Docker](docs/docker.md)
- [Contrato de datos candidato](docs/data-contract.md)
- [Persistencia PostgreSQL](docs/postgresql-persistence.md)
- [Monitoreo con PostgreSQL](docs/monitoring-persistence.md)
- [Estado reciente en Redis](docs/redis-live-state.md)
- [Experimentos y pruebas de integración](experiments/README.md)

## Colaboradores y licencia

FinNet es un proyecto universitario desarrollado por dos estudiantes para una asignatura de fuentes de datos. El código está disponible bajo la [licencia MIT](LICENSE). Los datos de terceros permanecen sujetos a sus propias condiciones y no quedan cubiertos automáticamente por la licencia del código.
