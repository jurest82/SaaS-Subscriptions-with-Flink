# Decisiones

## Arquitectura

![Arquitectura de la plataforma](docs/architecture.svg)

MRR es el ingreso mensual recurrente. El dashboard se alimenta solo del tópico `metrics`, nunca de datos guardados. En el diagrama, azul son los eventos, azul oscuro lo que alimenta el dashboard, verde la Verificación y gris punteado el control.

Todos los componentes corren como contenedores en una sola máquina virtual de AWS. El enunciado lo permite y el Schema Registry tiene que ser un contenedor de todos modos, porque la única integración de PyFlink que pude verificar es con un registro compatible con Confluent; con AWS Glue no la encontré. Mezclar servicios administrados con contenedores agregaba trabajo de red y permisos sin una ganancia clara. El costo es que todo vive en una sola máquina: si se cae, todo se detiene.

Uso el Schema Registry de Confluent, compatible con el formato `avro-confluent` de Flink; su licencia (Confluent Community License) es gratuita pero no es open source, y no uso Confluent Cloud. La máquina es x86_64 porque PyFlink solo publica paquetes de Linux para esa arquitectura.

Flink guarda el estado de cada cliente en RocksDB, con un checkpoint incremental cada 2 segundos, y escribe sus tres salidas con transacciones de Kafka. Tras una caída retoma desde el último checkpoint sin repetir ni perder mensajes, y quien lee solo ve lo confirmado. Un supervisor vuelve a enviar el job si se detiene, y un vigilante reinicia el TaskManager si queda vivo pero sin responder. Eso pasó dos veces en local y también en la máquina de AWS, y no encontré la causa.

Para controlar el gasto agregué, por iniciativa mía y no de la IA, un presupuesto mensual de 150 USD, por debajo del crédito de 160 USD. Cuenta el uso antes de créditos y avisa por correo al 50, 80 y 100 % del gasto real y al 100 % del pronóstico. Solo avisa: no apaga la instancia, porque eso tumbaría la plataforma.

## Capacidad

Todas las medidas son a 3.000 eventos por segundo en la máquina de AWS.

- **El job:** la primera versión procesaba 1.750 eventos por segundo y el retraso crecía sin parar. Casi todo el tiempo se iba en leer y escribir el estado de cada cliente por gRPC; la lógica tardaba 40 microsegundos por evento. Agrupar los clientes en 48 cubetas, con su estado en un `MapState` cuyas cachés viven en el proceso de Python, permitió sostener los 3.000. Con las métricas dentro del job, la máquina de 4 vCPU quedó justa (retraso de hasta 12 segundos) y pasé a una de 8 vCPU y 32 GiB, que cuesta 9,7 USD al día en lugar de 5. Subí el paralelismo del job de 3 a 6, porque los procesos de Python eran el techo.
- **El guion del enunciado:** el retraso de Flink tiene una mediana de 1,6 segundos y la latencia de extremo a extremo una de 0,5 (máximo 1,5). Reiniciar tarda de 32 a 34 segundos. El pico de churn en México bajó su MRR un 9,9 % y el NRR de 0,444 a 0,412 en 2 segundos. Con Simular caída, medido cuando el checkpoint era de 1 segundo, el job vuelve en 12 a 13 segundos, pero el retraso tarda cerca de un minuto en bajar de 5 segundos y el dashboard llegó a mostrar datos de 19 segundos. Es el único momento del guion en que pasa del límite de 5 segundos.
- **La Verificación:** la primera versión sumaba toda la tabla cada segundo. Con 9,4 millones de filas la suma tardaba 366 ms y el retraso de Flink llegó a 31 segundos; subestimé ese costo. Con totales acumulados y el pliegue de las filas de más de 10 minutos, una corrida de 30 minutos guardó 3.644.761 movimientos, los mismos que se emitieron, con diferencia 0,00 y la tabla estable por debajo de 2 millones de filas.
- **Las corridas largas:** a partir de unos 11 minutos aparecían atascos, con 51 episodios de retraso de más de 5 segundos en 47 minutos y picos de 25 segundos. Primero sospeché del disco, que escribía de 80 a 95 MiB/s con un tope de 125; lo subí a 500 MiB/s y los atascos siguieron. El problema estaba en RocksDB: cada checkpoint vacía su memoria a un archivo nuevo y, como los identificadores de los clientes son aleatorios, cada compactación reescribe la base entera de esa parte del job. Las 7 bases del TaskManager compartían un solo hilo de compactación, que estaba al 95 %. Mientras una base esperaba su turno, el checkpoint siguiente esperaba con ella, hasta 12 segundos, y con él las transacciones que el dashboard puede leer. Lo corregí con 5 hilos de compactación y un checkpoint cada 2 segundos en lugar de cada segundo, que reduce a la mitad los vaciados y las compactaciones. A cambio, la mediana del retraso pasó de 0,7 a 1,6 segundos. Resultado en una corrida de 45 minutos: **pendiente**.
- **Memoria y disco:** la memoria del TaskManager se estabiliza en unos 6 GiB y por eso no le puse límite. El disco crece mientras el generador corre: unos 8,5 GB en la primera hora, casi todo de Kafka hasta su retención de una hora, y después el estado de Flink sigue sumando unos 2,4 GB por hora. De ahí el disco de 200 GB y la pausa automática del generador a los 30 minutos.

## Métricas y dashboard

Las métricas de estado (MRR total, por país y por plan, clientes activos, ARPA, NRR y churn de clientes) salen del estado actual de cada cliente: en cada evento Flink resta la contribución anterior del cliente y suma la nueva, así que un evento tardío o una corrección no las descuadran. Los movimientos por ventana de 10 segundos (según el `event_time`) y el Quick Ratio acumulado desde el inicio suman los deltas de `mrr_movements`, correcciones incluidas. Un solo operador aplica los cambios y publica el tópico `metrics` cada 500 ms. Esos cambios viajan en el mismo checkpoint que los eventos y tras una caída las métricas se restauran desde el mismo punto. El backend lee el tópico y lo envía al navegador una vez por segundo.

## Verificación

Un servicio aparte lee `mrr_movements`, solo lo confirmado, y guarda cada mensaje en PostgreSQL con su partición y su offset como clave. Si se reinicia, no duplica ni pierde nada, porque guarda los offsets en la misma transacción que las filas. Las métricas del dashboard no salen de esta tabla; solo la sección de Verificación consulta su suma. En vivo usa totales acumulados, y la suma exacta sobre la tabla la calcula solo en pausa. Muestra el MRR guardado y la diferencia únicamente cuando el generador está en pausa, Flink no tiene retraso y las filas guardadas igualan los movimientos emitidos: tras una caída, con la pausa como única condición, la comparación daba diferencias falsas de decenas de miles de dólares, porque Flink todavía procesaba lo atrasado y el verificador no lo había guardado todo. Para que la tabla no crezca sin límite, cada minuto las filas de más de 10 minutos se pliegan en un subtotal, sin cambiar la suma.

## Acceso

La URL es una distribución de CloudFront con su certificado `*.cloudfront.net`, sin dominio propio. Su origen es la máquina, por HTTP en el puerto 8080, que solo acepta conexiones de CloudFront y tiene una IP fija para que la dirección no cambie si la máquina se apaga o se reconstruye. La página pide usuario y contraseña y guarda una cookie firmada de 12 horas; las credenciales viven cifradas en AWS Systems Manager. Hay dos límites: la contraseña cruza sin cifrar el tramo entre CloudFront y la máquina, que va en HTTP, y cualquier distribución de CloudFront puede llegar al puerto, de modo que solo el login protege. En producción el origen sería HTTPS o privado.

## Reiniciar y pausa automática

Reiniciar deja el estado inicial exacto: pausa el generador, detiene el job, borra y crea los tópicos, restaura los precios y las tasas, vacía la Verificación, publica los 100.000 clientes iniciales, borra los checkpoints y espera a que el job tenga los 100.000 clientes. Mientras dura, una marca impide que el supervisor vuelva a enviar el job a mitad.

Para proteger el disco mientras la URL sigue arriba 5 días, cuando el generador lleva 30 minutos corriendo sin parar el dashboard avisa y ofrece continuar otros 30 minutos o reiniciar. Si nadie decide en 3 minutos, el generador se pausa solo. Pausar, continuar o reiniciar pone la cuenta en cero. La prueba de 5 minutos del enunciado no se ve afectada.

## Duplicados

Flink guarda, por cliente, los eventos de los últimos 2 minutos con su `event_id` y descarta el que llega repetido. Dos minutos cubren de sobra los 30 segundos máximos entre un original y su copia (el límite es válido porque el generador es nuestro). Guardar todos los `event_id` haría crecer el estado con cada evento, no solo con cada cliente.

## Eventos tardíos

Cada evento se procesa al llegar, sin esperar 30 segundos, porque el dashboard debe verlo en menos de 5. Se inserta en el orden del cliente según su `event_time`, y como el tipo de movimiento sigue al tipo de evento, solo cambia el evento siguiente. Flink emite el movimiento del tardío y una corrección del siguiente, con su mismo tipo de movimiento y el delta que lo arregla. Así los acumulados por tipo (el Quick Ratio) y la suma total siguen exactos, que es lo que muestra la Verificación. El mismo mecanismo cubre un evento que llega antes que la compra o el registro inicial de su cliente. Quien consuma `mrr_movements` tiene que aceptar esos mensajes de corrección (`is_correction`).

## Plan anterior del cliente

El evento no trae el plan anterior, así que Flink lo guarda en su estado, por cliente, y lo actualiza con cada evento. El generador es el único que arma la lista de los 100.000 clientes iniciales, a partir de una semilla fija y con conteos exactos por país, plan y segmento. La publica en el tópico `customers_initial` y Flink la consume para llenar su estado. Así hay una sola fuente de la verdad, sin dos copias que puedan desalinearse; por eso rechacé la primera propuesta de abajo.

## Cambio de precio

Cada segundo, un hilo lee `plans` y `fx_rates` (el conector JDBC de Flink no existe para la versión 2.3) y guarda las versiones recientes de cada precio con su `updated_at`. Un evento usa la versión vigente en su `event_time`, así que un tardío conserva el precio viejo aunque llegue después del cambio. Límites: un evento del segundo siguiente al cambio puede salir con el precio viejo, y justo después de un reinicio del job un tardío que cruce un cambio de precio puede tomar el nuevo.

## Propuestas de la IA que rechacé

1. **Calcular los 100.000 clientes iniciales con la misma función en el generador y en Flink.** La IA propuso que cada componente armara la lista con una semilla fija, para no guardar nada. La rechacé porque no hay una fuente única de la verdad: si el código de uno se desfasa o uno falla a mitad, los datos no cuadran. Un solo componente arma la lista y la publica en un tópico que Flink consume.
2. **Contar el evento tardío en la ventana de 10 segundos en la que llegó.** La IA propuso ventanas según la hora de llegada porque son más simples. Las rechacé porque la hora del evento dice cuándo ocurrió el movimiento, que es lo que se quiere analizar. Si llega un evento tardío, se corrige la ventana a la que pertenece.
3. **Evitar el desorden de eventos de un mismo cliente desde el generador.** La IA propuso que el generador no emitiera otro evento de un cliente mientras uno suyo estuviera retrasado. La rechacé porque en un sistema real el productor no controla qué eventos llegan tarde, y con esa opción Flink nunca vería el caso que tiene que resolver.

## Producción en AWS y Confluent Cloud para 10 veces el volumen

En producción, Kafka pasaría a Amazon MSK y el job de Flink a Amazon Managed Service for Apache Flink, que ya trae los checkpoints y la recuperación automática. El costo mensual estimado se calcula al final.

## Ambigüedades del enunciado

- **Moneda de República Dominicana:** el enunciado indica USD, pero el resto de los países usa su moneda local y la tabla `fx_rates` guarda una tasa a USD por moneda. Los precios de República Dominicana se manejan en pesos dominicanos (DOP), para que la tasa de cambio tenga sentido.
- **Eventos tardíos frente a coherencia:** el enunciado pide eventos coherentes y que el 3 % llegue tarde. Un evento tardío no puede romper la coherencia de un cliente, así que Flink corrige los movimientos cuando llega.
- **Evento tardío frente a cambio de precio:** el enunciado no dice qué precio lleva un evento que ocurrió antes de un cambio pero llega después. Se usa el precio vigente en su `event_time`, no el del momento en que Flink lo procesa, porque así "los anteriores conservan el viejo" se cumple también con los eventos desordenados.
- **MRR anterior del cliente:** es lo que el cliente venía pagando, no el precio actual del plan anterior.
- **Campos adicionales en los mensajes de salida:** `event_id`, `is_correction` y `processed_at` se agregan a `membership_events_enriched` y `mrr_movements`. El primero liga cada movimiento con su evento, el segundo marca los ajustes de eventos tardíos y el tercero permite medir la latencia de extremo a extremo.
- **Reactivación:** el enunciado no dice si un cliente que canceló puede volver a comprar. Por simplicidad, no hay reactivaciones: toda compra es un cliente nuevo y siempre produce un movimiento `new`.
- **Cambios de plan:** el enunciado no dice a qué plan puede pasar un cliente ni qué ocurre en los extremos. Para simplificar, los planes se ordenan por precio (Emprendedor, Pyme, Pro y Plus) y un cambio mueve un solo escalón: nadie sube desde Plus ni baja desde Emprendedor. En una suscripción real un cliente puede saltar varios planes.
- **Escenarios al 80 %:** el enunciado pide que durante 60 segundos el 80 % de los eventos de México sean churn, pero también que nadie cancele dos veces. A partir de unos 2.300 eventos por segundo, los clientes de México se agotan antes de los 60 segundos: a 3.000 por segundo, en la simulación del generador, se agotan hacia el segundo 45. Decidí que el 80 % es un tope: cuando no quedan clientes elegibles en el país, el generador completa con el resto de la mezcla, sobre todo compras, que crean clientes nuevos, y el país se recupera después del escenario. Para que quien use la plataforma lo sepa sin ayuda, la interfaz muestra junto al botón los clientes activos del país y avisa cuando el escenario está limitado. La campaña de upgrades en Colombia no se limita, porque cada cliente puede subir hasta tres escalones.
- **Escenarios a la vez:** el enunciado no dice si los dos escenarios pueden coincidir. Se permite, porque afectan a países distintos.
- **Reiniciar y los precios:** el enunciado pide que todo vuelva al estado inicial exacto, así que Reiniciar también restaura los precios y las tasas de `plans` y `fx_rates`, no solo los clientes.
