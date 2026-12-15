# Persistencia PostgreSQL

La capa `finnet.persistence` almacena instantáneas del contrato candidato 1.0. La integración opcional con monitoreo se describe en `docs/monitoring-persistence.md`. Instalar `python -m pip install -r requirements-persistence.txt` y proporcionar un DSN mediante la configuración del proceso, sin guardarlo en el repositorio.

## Uso y recuperación

Crear `Persistence(dsn)`, ejecutar `migrate()` y `acquire_writer()`, y registrar los umbrales inmutables con `register_config(config_version, signal_threshold_per_share, minimum_net_margin=...)`, como cadenas decimales. La conexión y su bloqueo consultivo son exclusivos de un escritor cooperante por base; el llamador debe serializar todas las llamadas y restringir el acceso de otros escritores SQL. Tras un fallo de conexión, dejar de procesar, cerrar la instancia y abrir otra. Antes de recuperar, reintentar operaciones de resultado incierto con los mismos identificadores, revisiones y datos: `write` compara el estado durable dentro de la transacción y confirma si coincide, o inserta si no existe. Una revisión anterior a la durable se rechaza porque ya no puede comprobarse su contenido. Si la operación no puede reconciliarse, no llamar a `recover` y comunicar degradación. Tras reconciliar, llamar `recover(timestamp_utc, pending_reconciled=True)` para cerrar episodios activos durables por `RESTART`, antes de aceptar snapshots nuevos. El indicador es una declaración del llamador, no una detección automática de pendientes. La recuperación asigna la siguiente revisión a partir del estado durable; un episodio cerrado no se reabre.

`write(evaluation=..., episode=(..., revision), summary=(..., revision))` acepta los diccionarios de `evaluation_json`, `episode_json` y `summary_json` en una transacción. Una misma evaluación o revisión con contenido distinto produce `Conflict`; las revisiones anteriores se rechazan. Para crear la siguiente revisión el integrador debe leer el estado durable actual y conservar la misma revisión y contenido durante los reintentos. Los contadores de resúmenes no pueden disminuir. No hay reintentos automáticos ni cola durable. Un error se propaga y no se comunica éxito; ante una confirmación incierta puede reintentarse antes de la recuperación. Esto no garantiza entrega exactamente una vez ni preserva datos que nunca llegaron a la base. Si un proceso termina sin conservar sus operaciones no confirmadas, la cobertura afectada es desconocida y debe comunicarse como degradada.

La capa valida campos, decimales, fechas, estados, cobertura, umbral y ecuaciones financieras cuando sus operandos son conocidos. Beneficio neto informado exige margen y otros costos conocidos. Los opcionales ausentes o nulos permanecen desconocidos. Las comparaciones financieras usan aritmética racional exacta derivada de `Decimal`, sin float ni redondeo; no certifican la calidad de los datos de origen ni ejecución.

## Migración y retención

La migración crea la versión 3 únicamente en un esquema sin objetos FinNet y rechaza versiones desconocidas, incluidas las versiones 1 y 2 del prototipo previo. No modifica ni elimina esas instalaciones: requieren una migración explícita futura. Se comprueba la versión antes de cada operación de escritura; no se audita la integridad de todas las tablas ante alteraciones SQL externas.

No hay purga automática ni manual. Los registros se conservan durante el MVP; la política de retención y compactación queda fuera del alcance inicial. El almacenamiento crecerá y debe supervisarse.

## Pruebas

Definir `FINNET_TEST_DATABASE_URL` para una base PostgreSQL exclusiva y descartable y ejecutar `.venv/bin/python -m unittest discover -s tests -v`. Cada prueba de integración crea y elimina su propio esquema temporal. Sin esa variable las pruebas PostgreSQL se omiten.
