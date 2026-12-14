# Experimento de datos públicos de Polymarket

Sonda exploratoria de cinco a diez mercados binarios activos. Usa la versión del mercado para asociar resultados con `clobTokenIds` (v1) o `positionIds` (v2), consulta ambos libros y observa dos conexiones sucesivas al WebSocket. No envía órdenes ni requiere credenciales.

Preparación desde la raíz (Python 3.10 o posterior):

```sh
python3 -m venv .venv
.venv/bin/pip install -r experiments/requirements.txt
```

Pruebas unitarias sin red: `.venv/bin/python -m unittest discover -s tests -v`. Prueba real: `.venv/bin/python experiments/polymarket_probe.py --markets 5 --seconds 15`. El JSON se imprime en pantalla; puede redirigirse a un archivo local fuera del repositorio. Las dos conexiones duran hasta `seconds` cada una y la segunda comprueba la resuscripción tras cierre controlado. Los mensajes son observaciones y los timestamps de la fuente se conservan sin interpretación; los de recepción están en UTC. El programa tolera 429 con reintentos limitados, errores de red y libros vacíos.

El código de salida es 0 si se encuentra la cantidad solicitada de mercados, se consultan ambos libros de cada uno y las dos conexiones WebSocket reciben snapshots válidos de ambos activos sin errores registrados. Es 1 si falta alguna de esas condiciones o se registra un error, incluso parcial. El campo `summary` del JSON indica el resultado y detalla los fallos; se conservan también los errores por mercado y conexión. Un libro sin asks o una ventana sin cambios de precio no constituyen por sí mismos un error, y no se requiere encontrar arbitraje.

Las respuestas REST no son simultáneas, las cotizaciones pueden cambiar y el programa no reconstruye el libro ni calcula costos o ganancias. La disponibilidad pública no acredita derechos de redistribución; revisar condiciones antes de publicar datos. Fuentes: https://docs.polymarket.com/market-data/market-details, https://docs.polymarket.com/api-reference/market-data/get-order-book y https://docs.polymarket.com/market-data/websocket/market-channel.

## Integración real del monitor de episodios

Desde la raíz: `.venv/bin/python -m experiments.monitoring_integration_check --seconds 60 --interval 5 --report .local-context/reports/monitoring-integration.json`. La carpeta debe existir. Selecciona un mercado v1 y consulta metadatos Gamma, CLOB y ambos libros antes de observar; no utiliza credenciales ni envía órdenes. Mantiene los límites de frescura de 5 segundos del experimento del detector y estima un tamaño a partir de los mínimos y mejores asks REST, sin garantizar profundidad. Al final cierra la conexión intencionalmente y deja transcurrir otro intervalo para observar la invalidación. El reporte completo contiene datos reales y debe permanecer privado. Las transiciones positivas se prueban por separado con datos sintéticos en `tests/test_episodes.py` y `tests/test_monitoring.py`. La ausencia de cambios WebSocket o de señales positivas no demuestra un fallo por sí sola; el reporte distingue ausencia de actualizaciones, períodos silenciosos y ausencia de evaluaciones económicamente válidas. Código de salida 0 requiere al menos una evaluación válida y comprobaciones de integridad y desconexión aprobadas. Los timestamps de origen antiguos pueden provocar descartes legítimos; no se asume que el libro esté incorrecto ni se relajan umbrales.

## Integración real del tracker

Desde la raíz, con el entorno preparado: `.venv/bin/python -m experiments.orderbook_integration_check --seconds 15`. La prueba selecciona un mercado público activo, verifica ambos snapshots y los cambios recibidos, cierra intencionalmente la primera conexión y exige snapshots nuevos en la segunda. Cada ventana dura entre 1 y 60 segundos; no recibir cambios no es un fallo. Imprime un resumen JSON sin mensajes crudos y devuelve 0 solo si se verifican las transiciones y no hay errores inesperados. La prueba no se ejecuta con la suite unitaria. Una reconexión controlada no demuestra recuperación ante toda caída real ni ausencia de pérdida silenciosa de eventos.

## Integración real del detector

Ejecutar desde la raíz: `.venv/bin/python -m experiments.arbitrage_integration_check --seconds 30 --sizes 10 25 50 --max-age 5 --report .local-context/reports/arbitrage-integration.json`. La carpeta de destino debe existir. El reporte contiene cotizaciones y datos de mercado, por lo que debe mantenerse local; la salida estándar solo resume estados y motivos. Selecciona un mercado v1 con precios indicativos entre 0.2 y 0.8 y requiere ambos snapshots y estado READY, no una oportunidad positiva. El mínimo en participaciones proviene de los dos libros REST y el mínimo monetario de Gamma; `mos` se registra con unidad desconocida. Se muestran margen bruto, margen tras tarifas y beneficio neto total solo si se conocen costos adicionales. Los límites temporales no garantizan sincronización ni detección de mensajes perdidos; la edad de confirmación independiente es desconocida. La tarifa se estima sin redondeo por ejecución. La prueba no realiza órdenes y no verifica el derecho a redistribuir datos.
