# Decisiones

**Autor:** Juan Pablo Restrepo · 3 de diciembre de 2026

## Arquitectura

![Arquitectura de la plataforma](docs/architecture.svg)

Todas las piezas corren como contenedores en una sola máquina virtual de AWS. El usuario entra al backend por CloudFront, con HTTPS y login. El generador publica los eventos en Kafka (azul). Flink los lee, busca el plan anterior del cliente en el estado que guarda de cada uno y el precio vigente en PostgreSQL, y escribe a la vez tres salidas: el evento enriquecido, el movimiento de MRR y el cambio en las métricas. Flink guarda su estado cada 2 segundos y escribe con transacciones de Kafka, así que tras una caída retoma sin repetir ni perder nada. Las métricas del dashboard salen solo del tópico `metrics` (azul oscuro). Aparte, el verificador guarda cada movimiento en PostgreSQL para comparar el MRR que resulta de sumarlos con el del dashboard (verde). Las líneas grises punteadas son el control: el backend maneja el generador, cambia los precios y simula la caída de Flink.

## Duplicados

Flink guarda, por cliente, los eventos de los últimos 2 minutos con su `event_id`, y descarta un evento si su `event_id` ya está entre ellos. Dos minutos sobran, porque la copia de un evento llega como mucho 30 segundos después del original. No guardo todos los `event_id`, porque el estado crecería con cada evento.

## Eventos tardíos

Cada evento se procesa al llegar, sin esperar a los retrasados, porque el dashboard debe verlo en menos de 5 segundos. Un evento tardío se inserta en la historia del cliente en el lugar que le corresponde por su `event_time`. Como el plan en que queda el cliente depende solo de cada evento, el tardío altera únicamente al evento que le sigue: cambia el MRR del que parte, y por lo tanto su delta, pero no su tipo de movimiento. Flink emite el movimiento del tardío y una corrección del evento siguiente, del mismo tipo y con el delta que lo ajusta, marcada con `is_correction`. Así los totales de cada tipo de movimiento y la suma de todos quedan exactos en cualquier orden de llegada, que es lo que la Verificación muestra como 0,00. El mismo mecanismo cubre un evento que llega antes que la compra o el registro inicial de su cliente.

## Plan anterior del cliente

El evento no trae el plan anterior, así que Flink guarda el plan actual de cada cliente en su estado y lo actualiza con cada evento. Los 100.000 clientes iniciales los arma solo el generador, con una semilla fija y conteos exactos por país, plan y segmento, y los publica en `customers_initial` para que Flink llene su estado: así hay una sola fuente de la verdad. Para que ese estado no crezca sin límite, Flink olvida a un cliente 2 minutos después de que cancela, ya que no hay reactivación y ningún evento suyo puede llegar pasados 30 segundos.

## Cambio de precio

Dentro del job, un hilo lee `plans` y `fx_rates` cada segundo y guarda en memoria las versiones recientes de cada precio con la hora en que cambiaron (`updated_at`). Cada evento usa la versión vigente en su `event_time`, así que un tardío conserva el precio viejo aunque llegue después del cambio.

## Propuestas de la IA que rechacé

1. **Que el generador y Flink calcularan cada uno los 100.000 clientes iniciales.** La IA propuso que ambos los generaran con la misma función y la misma semilla, para no guardar ni enviar nada. La rechacé porque deja dos copias de la verdad: basta un cambio de código en uno solo, o un fallo a mitad de camino, para que los datos dejen de cuadrar sin que nadie lo note. En su lugar, el generador arma la lista y la publica en un tópico que Flink consume.
2. **Que un evento tardío contara en la ventana de 10 segundos en que llegó.** La IA lo propuso porque es más simple: una ventana cerrada no se vuelve a tocar. La rechacé porque las ventanas mostrarían cuándo llegó cada movimiento y no cuándo ocurrió, que es lo que interesa al negocio. En su lugar, cada tardío corrige la ventana a la que pertenece.
3. **Que el generador evitara el desorden.** La IA propuso no emitir un evento nuevo de un cliente mientras tuviera otro retrasado, para que Flink nunca recibiera eventos desordenados de un mismo cliente. La rechacé porque en un sistema real el productor no controla qué llega tarde, y la simplificación habría escondido justo el problema que Flink debe resolver.

## Producción en AWS y Confluent Cloud para 10 veces el volumen

Comparo tres formas de llevar la plataforma a producción con 10 veces el volumen. La primera reparte los mismos contenedores en varias máquinas EC2. La segunda usa servicios administrados de AWS: MSK para Kafka, Managed Service for Apache Flink para el job, RDS para PostgreSQL, y Fargate, Lambda y S3 para el verificador, la API y la interfaz. La tercera lleva Kafka, el Schema Registry y Flink a Confluent Cloud y deja el resto en AWS.

Las tres atienden la misma carga: 30.000 eventos por segundo a toda hora, unos 26 TB al mes según el tamaño medido de los mensajes. Todas guardan los mensajes en tres zonas de disponibilidad y PostgreSQL en dos. Flink recibe en todas 48 unidades de cómputo, porque hoy usa unos 3,3 vCPU a 3.000 eventos por segundo y necesita margen para ponerse al día después de una caída. Los tópicos pasan de 3 a 48 particiones, una por tarea. Los precios son bajo demanda en us-east-1, sin monitoreo ni impuestos.

|                   | Contenedores en EC2                                                                            | Servicios administrados de AWS                          | AWS con Confluent Cloud                                                    |
| ----------------- | ---------------------------------------------------------------------------------------------- | ------------------------------------------------------- | -------------------------------------------------------------------------- |
| Costo mensual     | ≈ 6.000 USD                                                                                    | ≈ 6.600 USD                                             | ≈ 11.500 a 13.500 USD                                                      |
| Mayores costos    | Tráfico entre zonas 2.312, Flink 2.216                                                         | Flink 4.175, MSK 1.374                                  | Flink 7.358, Kafka 3.700 a 5.700                                           |
| Operación         | El equipo parchea, actualiza y respalda                                                        | AWS parchea, actualiza y respalda                       | Como la segunda, con dos proveedores                                       |
| Confiabilidad     | Kafka resiste la caída de una zona, pero el JobManager de Flink y PostgreSQL no conmutan solos | MSK, RDS y Flink se recuperan solos                     | Kafka con 99,99 % de disponibilidad garantizada                            |
| Escalado          | Agregar máquinas a mano                                                                        | Cambiar KPU, brokers o tareas                           | Kafka escala solo                                                          |
| Seguridad         | A cargo del equipo                                                                             | Cifrado e IAM integrados                                | Como la segunda, pero los datos salen de AWS por un enlace privado         |
| Cambios de código | Casi ninguno                                                                                   | Empaquetar el job, la API en Lambda y la interfaz en S3 | Reescribir el job en SQL o Table API, la API en Lambda y la interfaz en S3 |

AWS cobra el tráfico entre zonas a 0,01 USD por GB en cada sentido. Por eso la primera paga sobre todo la replicación de Kafka y de PostgreSQL, que MSK y RDS no cobran. Confluent publica sus precios en rangos que dependen de la región, y su costo incluye el enlace privado con AWS.

En las tres habría que repartir entre varias tareas dos piezas que hoy corren en una sola: la que combina las métricas y el verificador. A 30.000 eventos por segundo, cada una se saturaría.

Consideré Kinesis Data Streams en lugar de MSK y lo descarté. Kinesis cobra por registro, y con más de 90.000 mensajes por segundo de unos 100 bytes costaría unos 4.900 USD al mes, frente a 1.374 de MSK.

Recomiendo los servicios administrados de AWS, aunque cuesten unos 600 USD más al mes que los contenedores. AWS se encarga de los parches, las actualizaciones, los respaldos y la conmutación, así que mantener la plataforma es más fácil y alcanza con un equipo más pequeño. Confluent Cloud tiene un Kafka que escala solo y más de cien conectores administrados, pero con la misma carga costaría entre 5.000 y 6.900 USD más al mes.

## Ambigüedades del enunciado

Como el enunciado no resuelve dudas durante la prueba, decidí lo ambiguo y lo documenté.

**Moneda de República Dominicana.** El enunciado pone sus precios en USD, mientras Colombia y México usan su moneda local. Usé pesos dominicanos (DOP), para que los tres países pasen por la misma conversión a USD.

**Cambios de plan.** El enunciado no dice a qué plan puede pasar un cliente. Ordené los planes por precio (Emprendedor, Pyme, Pro y Plus), y cada upgrade o downgrade mueve un solo escalón, así que nadie sube desde Plus ni baja desde Emprendedor.

**Reactivación.** El enunciado no dice si un cliente que canceló puede volver. Decidí que no: toda compra es un cliente nuevo y produce un movimiento `new`.

**Eventos tardíos y coherencia.** El enunciado pide eventos coherentes y, a la vez, que el 3 % llegue tarde. Un tardío nunca deja a un cliente en un estado imposible, porque Flink lo pone en su lugar y corrige los movimientos que afecta.

**Eventos tardíos y cambio de precio.** Si el precio de un plan cambia mientras un evento viene retrasado, ese evento usa el precio que regía cuando ocurrió y no el que rige cuando llega. Así los eventos anteriores al cambio conservan el precio viejo aunque lleguen después, como pide el enunciado.

**MRR antes del evento.** El evento enriquecido lleva el MRR del cliente antes y después del evento. Si el precio de su plan cambió desde que lo contrató, el MRR de antes es lo que el cliente venía pagando y no el precio nuevo, porque un cambio de precio solo se aplica a las compras y los cambios de plan posteriores.

**Campos adicionales.** Las salidas llevan tres campos que el enunciado no pide: `event_id`, que liga cada movimiento con su evento; `is_correction`, que marca las correcciones de los tardíos; y `processed_at`, que registra cuándo lo emitió Flink.

**El 80 % de los escenarios.** El pico de churn no siempre puede llevar al 80 % los eventos de México durante 60 segundos: si los clientes activos del país no alcanzan para la velocidad elegida, se agotan antes (con los 45.000 iniciales, a partir de unos 2.300 eventos por segundo). Por eso el 80 % es un tope. Cuando ya no quedan clientes que puedan cancelar, el generador completa con el resto de la mezcla, y la interfaz muestra los clientes activos del país junto al botón y avisa cuando el escenario está limitado.

**Escenarios simultáneos.** El enunciado no dice si los dos escenarios pueden coincidir. Lo permití, porque cada uno afecta a un país distinto.

**Reiniciar y los precios.** Reiniciar también restaura los precios y las tasas de cambio, porque el enunciado pide volver al estado inicial exacto y un precio cambiado lo impediría.
