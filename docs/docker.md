# Infraestructura Docker

FinNet utiliza Docker Engine y Docker Compose para ejecutar un recolector observacional continuo y un dashboard de solo lectura. También se necesita OpenSSL e internet para descargar las imágenes, instalar dependencias y consultar las API públicas de Polymarket. No se necesitan credenciales de trading ni se envían órdenes.

## Servicios

- `postgres`: PostgreSQL 17.11, con volumen persistente para evaluaciones, episodios y resúmenes.
- `redis`: Redis 7.4.12, con proyección temporal del estado en vivo, sin volumen.
- `collector`: descubre mercados binarios, sigue libros mediante CLOB WebSocket y publica las evaluaciones en PostgreSQL y Redis.
- `web`: backend FastAPI y dashboard en `http://localhost:8000/`; lee Redis para la vista en vivo y PostgreSQL para historial y series.
- `finnet`: experimento observacional acotado, disponible mediante el perfil `experiment`.

PostgreSQL y Redis usan una red interna sin puertos publicados. El collector dispone de acceso saliente; el servicio web publica el puerto 8000. La imagen de la aplicación usa Python 3.12.14 slim.

## Inicio

Desde una clonación nueva, en la carpeta del repositorio, generar una contraseña privada para PostgreSQL y arrancar los servicios:

```sh
(umask 077 && openssl rand -hex 32 > .postgres_password)
docker compose up --build
```

Abrir `http://localhost:8000/`. El primer arranque descarga imágenes y dependencias y puede tardar; el collector necesita conexión y mercados elegibles para generar observaciones. Una vista sin señales positivas no implica una falla. El acceso, la visualización y la publicación de datos están sujetos a las condiciones de terceros.

Opcionalmente, para usar un archivo de contraseña fuera del repositorio, copiar `.env.example` a `.env` y asignar a `FINNET_DB_PASSWORD_FILE` su ruta absoluta. El secreto de Compose es un archivo montado, no se copia a la imagen; su seguridad depende del anfitrión y del acceso al daemon Docker. No usar una contraseña de otro servicio ni registrar su contenido.

## Operación

```sh
docker compose ps
docker compose logs -f collector web
docker compose stop
docker compose up -d
```

`stop` detiene los servicios sin borrar contenedores ni volumen; `up -d` los reanuda. `docker compose down` elimina contenedores y redes, pero conserva el volumen PostgreSQL. No usar `down -v` si se desea conservar el historial. Cambiar el archivo de contraseña después de inicializar el volumen no cambia automáticamente la contraseña de PostgreSQL. El volumen no sustituye un respaldo y no hay purga automática.

## Experimento acotado

```sh
docker compose --profile experiment run --rm finnet
```

El experimento observa un mercado público durante aproximadamente 20 segundos y termina. Usa PostgreSQL y Redis de este proyecto Compose; es una prueba de integración, no un sustituto del collector continuo. Puede fallar por conectividad o ausencia de mercados elegibles.

## Limitaciones

Las señales son observacionales y no acreditan una ganancia ejecutable. PostgreSQL y Redis no comparten transacción; Redis es efímero y puede mostrar temporalmente un estado anterior durante una partición. Los lotes no confirmados en memoria pueden perderse. El usuario PostgreSQL inicial tiene privilegios administrativos en este entorno local. Las etiquetas de imágenes y las dependencias no están fijadas por digest o archivo de bloqueo, por lo que una reconstrucción futura puede diferir.
