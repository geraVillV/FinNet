# Contrato de datos de FinNet

**Estado: candidato 1.0, pendiente de revisión y aprobación del segundo integrante.** Este documento propone la interfaz entre el monitoreo y el dashboard; todavía no es una interfaz definitivamente estable ni describe componentes ya implementados. El MVP es observacional y binario: no ejecuta órdenes. La elegibilidad multirresultado será investigada por separado.

## Convenciones

- El contrato público usa `contract_version: "1.0"`, independiente de `schema_version: "2"` del modelo interno actual.
- Los campos obligatorios siempre están presentes. Los opcionales pueden omitirse o ser `null`; en ambos casos significan desconocido o no aplicable, nunca cero. Un campo obligatorio expresamente anulable siempre está presente, incluso cuando vale `null`.
- `Decimal` se transmite como cadena decimal finita, sin notación exponencial; no se usan números binarios de punto flotante para importes. `size` es la cantidad de participaciones de cada token, y precios, costos y márgenes usan unidades del colateral aplicable. No convertir la moneda implícitamente.
- Los timestamps son cadenas ISO 8601 en UTC con sufijo `Z`. Los intervalos de resúmenes son `[window_start, window_end)`.
- Todos los identificadores son cadenas opacas; los ejemplos son sintéticos. `strategy` vale `BINARY_YES_NO` en el MVP.
- `config_version` identifica una configuración inmutable, incluidos tamaños, umbral de señal, cadencia, universo y límites de vigencia. `universe_id` identifica una composición y período de vigencia del universo definido para el monitoreo. Cambios de composición o configuración crean versiones nuevas; no se mezclan estadísticas de versiones distintas.

## MarketEvaluation

Un intento completado para un mercado y tamaño. Identidad, estado del mercado, vigencia y sincronización de ambos libros, profundidad, mínimos aplicables y tarifas deben poder comprobarse para que la evaluación sea económicamente completa. Esto no demuestra ejecución ni ausencia de mensajes perdidos.

| Campo | Tipo | Presencia y significado |
| --- | --- | --- |
| `contract_version` | cadena | Obligatorio. Versión pública. |
| `evaluation_id` | cadena | Obligatorio. Identificador estable del intento, programado o adicional, reutilizado en reintentos. |
| `condition_id`, `yes_token`, `no_token` | cadena | Obligatorios. Mercado y activos complementarios. |
| `strategy`, `config_version` | cadena | Obligatorios. Estrategia y configuración aplicada. |
| `size` | Decimal | Obligatorio, positivo. Participaciones por componente. |
| `evaluated_at` | timestamp UTC | Obligatorio. Instante de evaluación. |
| `status`, `reason_code` | cadena | Obligatorios. Clasificación y primer motivo del detector. |
| `is_valid` | booleano | Obligatorio. Indica evaluación económicamente completa. |
| `signal_positive` | booleano | Obligatorio. Señal calculada según la regla siguiente. |
| `yes_source_timestamp`, `no_source_timestamp`, `yes_received_at`, `no_received_at` | timestamp UTC | Opcionales. Tiempos de origen y recepción de cada libro. |
| `yes_best_ask`, `no_best_ask`, `yes_depth`, `no_depth` | Decimal | Opcionales. Mejores asks y profundidad disponible en participaciones. |
| `yes_cost`, `no_cost`, `yes_fee`, `no_fee` | Decimal | Opcionales. Costos de compra y tarifas taker estimadas para `size`. |
| `gross_margin`, `trading_margin`, `other_costs`, `total_net_profit` | Decimal | Opcionales. Importes para el tamaño completo. |
| `fee_estimation` | cadena | Opcional. Método de estimación, actualmente `unrounded_per_level`. |

Para `is_valid=true`, `trading_margin` debe estar disponible. El umbral de señal `signal_threshold_per_share` pertenece a `config_version`, se expresa en colateral por participación y es no negativo. La regla es `signal_positive = is_valid AND trading_margin / size > signal_threshold_per_share`. En una evaluación inválida es `false` por convención de clasificación, **no** una observación económica negativa. Para umbral cero equivale a margen tras tarifas estrictamente positivo. El umbral es distinto del mínimo de margen neto del detector.

`gross_margin = size - yes_cost - no_cost`; `trading_margin = gross_margin - yes_fee - no_fee`; `total_net_profit = trading_margin - other_costs` solo cuando todos esos importes son conocidos. `gross_margin` puede estar disponible en una evaluación inválida, pero no acredita una señal. Las tarifas son estimaciones sin redondeo por ejecución: el libro agregado no permite conocer cada ejecución. El beneficio neto total es estimado, no realizado, y requiere costos adicionales conocidos; tampoco elimina riesgo de ejecución.

### Estados y motivos del detector actual

| `status` | Interpretación |
| --- | --- |
| `INVALID_MARKET` | Identidad incompatible o versión no soportada; evaluación inválida. |
| `INSUFFICIENT_DATA` | No pudo verificarse alguna condición necesaria; evaluación inválida. |
| `TRADING_CANDIDATE` | Margen tras tarifas positivo y otros costos desconocidos; evaluación válida. |
| `POTENTIAL_OPPORTUNITY` | Margen neto total estimado supera el mínimo neto configurado; evaluación válida, sin garantía de ejecución. |
| `NO_OPPORTUNITY` | Evaluación válida que no supera el criterio económico interno del detector. |

`NO_OPPORTUNITY` puede tener `trading_margin > 0` cuando el beneficio neto no supera el mínimo neto. Por ello `signal_positive` se calcula con la fórmula anterior, no a partir del estado: una señal puede existir sin oportunidad neta y un umbral de señal mayor que cero puede hacer que una oportunidad neta no sea señal bajo esa configuración. En el detector actual, los tres últimos estados se producen después de comprobar los datos exigidos; el adaptador deberá confirmar esa correspondencia y las restricciones realmente aplicables antes de marcar válido.

El `reason_code` conserva el **primer** motivo registrado, no una lista exhaustiva: `UNSUPPORTED_VERSION`, `INCOMPATIBLE_TOKENS`, `CONNECTION_CHANGED`, `DESYNCED`, `MARKET_NOT_READY`, `STALE_METADATA`, `MISSING_TIMESTAMPS`, `INCONSISTENT_TIMESTAMPS`, `STALE_BOOK`, `TIMESTAMP_SKEW`, `EMPTY_ASKS`, `INSUFFICIENT_DEPTH`, `UNKNOWN_CONSTRAINTS`, `BELOW_MINIMUM_SHARES`, `BELOW_MINIMUM_ORDER`, `UNKNOWN_FEES`, `TRADING_MARGIN_NOT_POSITIVE`, `POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS`, `NET_POSITIVE` o `NET_NOT_ABOVE_THRESHOLD`.

```json
{
  "contract_version": "1.0", "evaluation_id": "eval-001",
  "condition_id": "market-example", "yes_token": "yes-example", "no_token": "no-example",
  "strategy": "BINARY_YES_NO", "config_version": "config-1", "size": "10",
  "evaluated_at": "2026-12-14T12:00:00Z", "status": "TRADING_CANDIDATE",
  "reason_code": "POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS", "is_valid": true,
  "signal_positive": true, "yes_cost": "4.20", "no_cost": "5.40",
  "yes_fee": "0.02", "no_fee": "0.02", "gross_margin": "0.40",
  "trading_margin": "0.36", "other_costs": null, "total_net_profit": null,
  "fee_estimation": "unrounded_per_level"
}
```

En este ejemplo la configuración fija `signal_threshold_per_share` en `"0"`; `0.36 / 10 > 0`.

## OpportunityEpisode

Un episodio reúne observaciones positivas válidas para una combinación de mercado, estrategia, tamaño y configuración. No presupone continuidad real entre observaciones.

| Campo | Tipo | Presencia y significado |
| --- | --- | --- |
| `contract_version`, `episode_id`, `condition_id`, `strategy`, `config_version` | cadena | Obligatorios. Identidad, estrategia y configuración. |
| `size` | Decimal | Obligatorio. Participaciones por componente. |
| `status` | cadena | Obligatorio: `ACTIVE` o `CLOSED`. |
| `started_at`, `last_positive_at` | timestamp UTC | Obligatorios. Primera y última evaluación positiva observada. |
| `initial_trading_margin`, `last_trading_margin`, `max_trading_margin` | Decimal | Obligatorios. Márgenes estimados para `size`. |
| `ended_at` | timestamp UTC | Opcional; obligatorio en `CLOSED`. Instante detectado o registrado de cierre. |
| `end_reason` | cadena | Opcional; obligatorio en `CLOSED`. Causa del cierre. |

Una evaluación válida con `signal_positive=true` inicia `ACTIVE` si no existe episodio activo para la combinación; las evaluaciones positivas posteriores actualizan `last_positive_at`, último margen y máximo sin crear episodios por mensaje. El sistema conserva apertura, estado consolidado y cierre; la frecuencia de actualizaciones significativas se configura por acuerdo. Una evaluación válida con `signal_positive=false` cierra por `ECONOMIC_END`, es decir, el margen no supera el umbral de señal, aunque pueda seguir siendo positivo. La invalidez o expiración cierra por `DATA_LOSS`; una desconexión conocida por `DISCONNECTED`; la parada planificada por `OBSERVATION_END`; y una caída detectada al reiniciar por `RESTART`. Un cambio de configuración cierra el episodio anterior por `CONFIG_CHANGE`. Si coinciden causas, una desconexión conocida tiene prioridad sobre pérdida de datos; no se inventa una causa económica ante datos inválidos. Tras el cierre, una señal posterior inicia un episodio nuevo.

`last_positive_at - started_at` es la ventana entre observaciones positivas, no prueba continuidad entre ellas; una sola observación produce cero. `ended_at` no afirma el momento exacto del fin económico. Los cierres `DATA_LOSS`, `DISCONNECTED`, `OBSERVATION_END`, `RESTART` y `CONFIG_CHANGE` son censurados. No se imputan señales durante huecos de información.

```json
{
  "contract_version": "1.0", "episode_id": "episode-001", "condition_id": "market-example",
  "strategy": "BINARY_YES_NO", "config_version": "config-1", "size": "10", "status": "CLOSED",
  "started_at": "2026-12-14T12:00:00Z", "last_positive_at": "2026-12-14T12:00:03Z",
  "initial_trading_margin": "0.36", "last_trading_margin": "0.20", "max_trading_margin": "0.36",
  "ended_at": "2026-12-14T12:00:04Z", "end_reason": "DISCONNECTED"
}
```

## MonitoringSummary

Resumen de cobertura y señales de un universo, configuración, estrategia, tamaño y ventana. La clave de identidad y deduplicación es `(universe_id, config_version, strategy, size, window_start, window_end)`; `size` debe normalizarse numéricamente para que `10` y `10.0` no dupliquen el resumen.

| Campo | Tipo | Presencia y significado |
| --- | --- | --- |
| `contract_version`, `universe_id`, `config_version`, `strategy` | cadena | Obligatorios. Versión, universo y configuración. |
| `size` | Decimal | Obligatorio. Tamaño por componente. |
| `window_start`, `window_end` | timestamp UTC | Obligatorios. Inicio inclusivo y fin exclusivo. |
| `expected_attempts` | entero o `null` | Obligatorio y anulable. Intentos programados en el universo y ventana. |
| `completed_attempts` | entero | Obligatorio. Intentos completados con evaluación registrada. |
| `valid_evaluations` | entero | Obligatorio. Evaluaciones completas. |
| `positive_evaluations` | entero | Obligatorio. Evaluaciones con `signal_positive=true`. |
| `episodes_started` | entero | Obligatorio. Episodios iniciados en la ventana. |
| `coverage` | Decimal o `null` | Obligatorio y anulable. Proporción de evaluaciones válidas entre intentos esperados. |

Contadores no negativos: `positive_evaluations <= valid_evaluations <= completed_attempts`; cuando `expected_attempts` es conocido, `completed_attempts <= expected_attempts`. `coverage = valid_evaluations / expected_attempts`, redondeada para presentación; es `null` si el denominador es cero o desconocido. Se cuentan intentos por mercado y tamaño en una cadencia programada, incluidos los no realizados durante caídas. La programación y su universo deben ser reconstruibles; si no se conoce el denominador, `expected_attempts` y `coverage` son `null`. Los eventos adicionales del WebSocket no aumentan el denominador ni los contadores de evaluaciones; para el resumen se toma una evaluación programada por intento. Un episodio puede iniciarse por una evaluación adicional y por eso `episodes_started` no tiene por qué ser menor que `positive_evaluations` programadas.

Con `valid_evaluations=0`, el dashboard indica **sin datos válidos**, nunca ausencia de oportunidades. Con cobertura parcial y cero positivos indica **sin señales observadas en las evaluaciones válidas** y muestra cobertura y denominadores; no extrapola a los períodos sin datos. `episodes_started` por hora de ventana programada puede usarse como frecuencia, siempre acompañado de cobertura; no equivale a frecuencia por hora válida. Los episodios y márgenes son observaciones, no rentabilidad ejecutada.

```json
{
  "contract_version": "1.0", "universe_id": "universe-1", "config_version": "config-1",
  "strategy": "BINARY_YES_NO", "size": "10", "window_start": "2026-12-14T12:00:00Z",
  "window_end": "2026-12-14T12:01:00Z", "expected_attempts": 60, "completed_attempts": 58,
  "valid_evaluations": 50, "positive_evaluations": 1, "episodes_started": 1, "coverage": "0.833333"
}
```

## Estado vigente, historial y recuperación

Redis almacenará la última evaluación por mercado, estrategia, tamaño y configuración, los episodios activos y resúmenes vigentes, con TTL configurable. El dashboard comprobará timestamps y expiración: una clave ausente o caduca significa estado desconocido o desactualizado, no ausencia de señal. PostgreSQL conservará episodios, resúmenes y evaluaciones recientes, incluidas las inválidas. Propuesta inicial configurable: evaluaciones 7 días, episodios 90 días y resúmenes 90 días; la retención definitiva queda sujeta al volumen y acuerdo del equipo. La eliminación de evaluaciones antiguas no debe alterar resúmenes ya consolidados.

Las escrituras son idempotentes: un `evaluation_id` estable identifica cada intento, un `episode_id` se asigna una vez al inicio y se reutiliza en actualizaciones y cierre, y el resumen usa su clave compuesta. Las actualizaciones de un episodio o resumen no deben reemplazar versiones más recientes con reintentos antiguos. No se identifican intentos distintos usando solo el contenido del libro, pues eso sesgaría la cobertura.

Se propone escribir primero en PostgreSQL y después actualizar Redis. No hay transacción entre ambos: un fallo intermedio puede dejar Redis atrasado o vacío. Un error de PostgreSQL debe marcar degradación y activar reintentos acotados con los mismos identificadores; sin cola durable se pueden perder registros aún no persistidos y el historial puede ser incompleto. Tras reiniciar se invalidan los estados vigentes anteriores, se cierran como `RESTART` los episodios activos recuperados de PostgreSQL y se esperan snapshots nuevos antes de publicar estado. Una evaluación positiva posterior abre un episodio nuevo. El dashboard debe tratar la información como desconocida hasta obtener datos vigentes; si falta programación persistida, la cobertura afectada es desconocida. El TTL no prueba la hora exacta de pérdida de datos.

## Compatibilidad y adaptadores pendientes

El detector existente devuelve `Evaluation` y los estados y motivos anteriores; usa segundos Unix para `evaluated_at` y tiempos de recepción, milisegundos Unix para tiempos de origen, `Decimal` interno y `net_margin` igual a `total_net_profit` cuando ambos existen. Un adaptador pendiente deberá convertir esos tiempos y decimales, generar identificadores estables, asociar la configuración, calcular `is_valid` y `signal_positive` y publicar el contrato. El detector actual solo soporta mercados `v1`, registra un motivo por evaluación, comprueba que el tick sea conocido sin validar toda orden propuesta y no implementa episodios, resúmenes ni persistencia. El experimento actual suprime evaluaciones repetidas; se necesita programación explícita para calcular cobertura sin sesgo por mensajes. No debe asumirse que `READY` prueba ausencia de pérdidas silenciosas.

Tras la aprobación conjunta, se propone versionado mayor y menor: añadir un campo opcional es compatible dentro de la misma versión mayor; cambiar significado, tipo, obligatoriedad o eliminar campos requiere una nueva versión mayor. Los consumidores ignorarán campos desconocidos y mostrarán estados o motivos desconocidos sin fallar. Mientras sea candidato, los detalles pueden cambiar antes de acordar una versión estable.

## Acuerdos pendientes con el equipo

Revisar el contrato y acordar universo y sus cambios, tamaños, cadencia, umbral de señal, límites de vigencia y desfase, TTL, ventanas de resumen, actualización significativa, retención y presentación de cobertura parcial. También definir cómo conservar la programación y comunicar degradación o cobertura desconocida. El alcance y la validación multirresultado requieren investigación posterior.
